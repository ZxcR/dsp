// Package chmigrate applies the migrations of lab to the ClickHouse database
// truth. ClickHouse has no transactions, so the journal records every statement
// before it runs: a run that stops half way leaves a mark, and later runs refuse
// to go on until a person has looked.
package chmigrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

const (
	journal = "truth.schema_migrations"

	// runningQueries is what a person runs to see whether a statement of a
	// stopped run still works. It needs SELECT ON system.processes.
	runningQueries = "SELECT query_id, elapsed, query FROM system.processes"

	createDatabase = "CREATE DATABASE IF NOT EXISTS truth"
	createJournal  = `CREATE TABLE IF NOT EXISTS ` + journal + ` (
    version    UInt32,
    name       String,
    checksum   String,        -- sha256 of the file
    statement  UInt32,        -- the statement that was started
    statements UInt32,
    applied    Bool,          -- all statements are done
    at         DateTime64(6, 'UTC')
) ENGINE = MergeTree ORDER BY (version, at)`
)

// limits are the time bounds of one run.
type limits struct {
	run        time.Duration // the whole run
	lockWait   time.Duration // waiting for another run
	lockPoll   time.Duration
	heartbeat  time.Duration // how often the holder of the lock shows life
	staleAfter time.Duration // silence after which the holder is taken for dead
}

var defaultLimits = limits{
	run:        5 * time.Minute,
	lockWait:   2 * time.Minute,
	lockPoll:   200 * time.Millisecond,
	heartbeat:  time.Second,
	staleAfter: 30 * time.Second,
}

type runner struct {
	conn   driver.Conn
	log    *slog.Logger
	limits limits
	now    func() time.Time // the clock of the deadlines of ctx
	// beforeStatement is a hook of the tests, called with the lock held.
	beforeStatement func(m migration, statement int)
}

// Run applies the migrations of files that are not applied yet. now is the clock
// that the deadline of ctx is read by. No error of Run contains the password.
func Run(ctx context.Context, cfg Config, files fs.FS, log *slog.Logger, now func() time.Time) error {
	return run(ctx, cfg, files, &runner{log: log, limits: defaultLimits, now: now})
}

func run(ctx context.Context, cfg Config, files fs.FS, r *runner) (err error) {
	defer func() { err = redact(err, cfg.Password) }()

	all, err := load(files)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, r.limits.run)
	defer cancel()

	var connected atomic.Bool
	r.conn, err = clickhouse.Open(&clickhouse.Options{
		Addr: []string{cfg.Addr},
		Auth: clickhouse.Auth{Username: cfg.User, Password: cfg.Password},
		// The journal must be readable as soon as the insert returns.
		Settings:     clickhouse.Settings{"async_insert": 0},
		DialContext:  dialer(ctx, &connected),
		MaxOpenConns: 2, // the statements and the heartbeat
		MaxIdleConns: 2,
	})
	if err != nil {
		return fmt.Errorf("open ClickHouse: %w", err)
	}
	defer func() {
		if cerr := r.conn.Close(); cerr != nil {
			r.log.Warn("closing ClickHouse connections", "error", redact(cerr, cfg.Password).Error())
		}
	}()

	// The lock and the journal live in truth, so the database comes first.
	if err := r.conn.Exec(ctx, createDatabase); err != nil {
		return fmt.Errorf("create database truth: %w", errors.Join(err, r.ended(ctx, err)))
	}
	connected.Store(true)
	lock, err := r.lock(ctx)
	if err != nil {
		return err
	}
	defer lock.release(ctx)

	return r.apply(ctx, all, lock)
}

// dialer makes the first handshake obey ctx. The driver does not: it would wait
// for a silent server until its own time limit, whatever signal arrives. Later
// connections are left alone, the lock is released after ctx is canceled.
func dialer(ctx context.Context, connected *atomic.Bool) func(context.Context, string) (net.Conn, error) {
	return func(dialCtx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", addr)
		if err == nil && !connected.Load() {
			context.AfterFunc(ctx, func() {
				if !connected.Load() {
					_ = conn.Close()
				}
			})
		}
		return conn, err
	}
}

// record is what the journal says about one version.
type record struct {
	version               uint32
	name, checksum        string
	statement, statements uint32 // reached and total
	applied               bool
}

func (r *runner) readJournal(ctx context.Context) ([]record, error) {
	rows, err := r.conn.Query(ctx, `SELECT version, name, checksum, max(statement), max(statements), max(applied)
FROM `+journal+` GROUP BY version, name, checksum ORDER BY version, name, checksum`)
	if err != nil {
		return nil, fmt.Errorf("read the journal: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var records []record
	for rows.Next() {
		var rec record
		if err := rows.Scan(&rec.version, &rec.name, &rec.checksum, &rec.statement, &rec.statements, &rec.applied); err != nil {
			return nil, fmt.Errorf("read the journal: %w", err)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the journal: %w", err)
	}
	return records, nil
}

// plan compares the journal with the files. It returns how many of the files are
// applied and the applied names that are newer than every file.
func plan(all []migration, records []record) (done int, newer []string, err error) {
	seen := map[uint32]bool{}
	for _, rec := range records {
		if !rec.applied {
			return 0, nil, partialError(rec)
		}
		if seen[rec.version] {
			return 0, nil, fmt.Errorf("the journal %s has two different records of number %04d", journal, rec.version)
		}
		seen[rec.version] = true
		if int(rec.version) > len(all) {
			newer = append(newer, rec.name)
			continue
		}
		m := all[rec.version-1] // load checked that the numbers are 1..n
		if m.name != rec.name {
			return 0, nil, fmt.Errorf("migration %s was applied, but the program has %s under this number", rec.name, m.name)
		}
		if m.checksum != rec.checksum {
			return 0, nil, fmt.Errorf("migration %s was changed after it had been applied: "+
				"restore the file and put the change into a new migration; nothing was executed", m.name)
		}
	}
	for done < len(all) && seen[all[done].version] {
		done++
	}
	for _, m := range all[done:] {
		if seen[m.version] {
			return 0, nil, fmt.Errorf("migration %s is not applied, but the later %s is; nothing was executed",
				all[done].name, m.name)
		}
	}
	if len(newer) > 0 && done < len(all) {
		return 0, nil, fmt.Errorf("migration %s is not applied, but the later %s is; nothing was executed",
			all[done].name, newer[0])
	}
	return done, newer, nil
}

func partialError(rec record) error {
	return fmt.Errorf("migration %s stopped at statement %d of %d, and ClickHouse has no transactions, "+
		"so a part of it may be in the database. Nothing was executed now. Check that the statement is not "+
		"still running (%s), undo the done part by hand or make sure that the whole file can run "+
		"again, then remove the mark with: DELETE FROM %s WHERE version = %d",
		rec.name, rec.statement, rec.statements, runningQueries, journal, rec.version)
}

func (r *runner) apply(ctx context.Context, all []migration, lock *lock) error {
	if err := r.conn.Exec(ctx, createJournal); err != nil {
		return fmt.Errorf("create the journal %s: %w", journal, errors.Join(err, r.ended(ctx, err)))
	}
	records, err := r.readJournal(ctx)
	if err != nil {
		return errors.Join(err, r.ended(ctx, err))
	}
	done, newer, err := plan(all, records)
	if err != nil {
		return err
	}
	if len(newer) > 0 {
		r.log.Info("the database has migrations newer than this program: an older version is running",
			"unknown", strings.Join(newer, ", "))
	}
	if done == len(all) {
		r.log.Info("no changes: all migrations of this program are applied", "applied", done)
		return nil
	}
	for _, m := range all[done:] {
		if err := r.applyOne(ctx, m, lock); err != nil {
			return err
		}
		r.log.Info("applied", "migration", m.name, "statements", len(m.statements))
	}
	r.log.Info("migrations finished", "new", len(all)-done)
	return nil
}

func (r *runner) applyOne(ctx context.Context, m migration, lock *lock) error {
	mark := func(statement int, applied bool) error {
		err := r.conn.Exec(ctx, `INSERT INTO `+journal+` SELECT ?, ?, ?, ?, ?, ?, now64(6, 'UTC')`,
			m.version, m.name, m.checksum, uint32(statement), uint32(len(m.statements)), applied)
		if err != nil {
			return fmt.Errorf("migration %s: write the journal: %w", m.name, errors.Join(err, r.ended(ctx, err)))
		}
		return nil
	}
	for i, statement := range m.statements {
		n := i + 1
		if r.beforeStatement != nil {
			r.beforeStatement(m, n)
		}
		if err := lock.check(ctx); err != nil {
			return fmt.Errorf("migration %s, before statement %d: %w", m.name, n, err)
		}
		if err := mark(n, false); err != nil {
			return err
		}
		if err := r.conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("migration %s failed at statement %d of %d, the journal %s keeps the mark: %w",
				m.name, n, len(m.statements), journal, errors.Join(err, r.ended(ctx, err)))
		}
	}
	return mark(len(m.statements), true)
}

// ended is the reason why ctx ended the query that returned err, or nil. The
// driver sets the deadline of ctx on the socket, which may fire a moment before
// ctx itself does. A timeout of the socket before the deadline is the time limit
// of the connection, not the end of ctx.
func (r *runner) ended(ctx context.Context, err error) error {
	if reason := ctx.Err(); reason != nil {
		return reason
	}
	deadline, ok := ctx.Deadline()
	if ok && errors.Is(err, os.ErrDeadlineExceeded) && !r.now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// redacted hides a secret in the text of an error and keeps errors.Is working.
type redacted struct {
	text string
	err  error
}

func (e redacted) Error() string { return e.text }
func (e redacted) Unwrap() error { return e.err }

func redact(err error, secret string) error {
	if err == nil || secret == "" || !strings.Contains(err.Error(), secret) {
		return err
	}
	return redacted{strings.ReplaceAll(err.Error(), secret, "[hidden]"), err}
}
