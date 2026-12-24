// Package chmigrate applies the migrations of a service to its ClickHouse
// database. ClickHouse has no transactions, so the journal records every
// statement before it runs: a run that stops half way leaves a mark, and later
// runs refuse to go on until a person has looked.
package chmigrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate"
)

const (
	journalName = "schema_migrations"
	lockName    = "migration_lock"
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
	conn      driver.Conn
	log       *slog.Logger
	limits    limits
	database  string
	journal   string // database.schema_migrations
	lockTable string // database.migration_lock
	// beforeStatement is a hook of the tests, called with the lock held.
	beforeStatement func(statement int)
}

// parsed is a migration with its statements.
type parsed struct {
	migrate.File
	statements []string
}

// The name of the database goes into the text of queries.
var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

func check(cfg config.ClickHouse, password config.Secret) error {
	var unset []string
	for _, v := range []struct{ name, value string }{
		{"DSP_CLICKHOUSE_ADDR", cfg.Addr},
		{"DSP_CLICKHOUSE_USER", cfg.User},
		{"DSP_CLICKHOUSE_DATABASE", cfg.Database},
		{"DSP_CLICKHOUSE_PASSWORD", password.Reveal()},
	} {
		if v.value == "" {
			unset = append(unset, v.name)
		}
	}
	if len(unset) > 0 {
		return fmt.Errorf("settings are not set: %s", strings.Join(unset, ", "))
	}
	if host, port, err := net.SplitHostPort(cfg.Addr); err != nil || host == "" || port == "" {
		return errors.New("DSP_CLICKHOUSE_ADDR: want host:port")
	}
	if !identifier.MatchString(cfg.Database) {
		return errors.New("DSP_CLICKHOUSE_DATABASE: want a name of lower case letters, digits and _")
	}
	return nil
}

func load(files fs.FS) ([]parsed, []migrate.File, error) {
	all, err := migrate.Load(files)
	if err != nil {
		return nil, nil, err
	}
	out := make([]parsed, len(all))
	for i, f := range all {
		statements, err := split(f.SQL)
		if err != nil {
			return nil, nil, fmt.Errorf("migration %s: %w", f.Name, err)
		}
		if len(statements) == 0 {
			return nil, nil, fmt.Errorf("migration %s: no statements", f.Name)
		}
		out[i] = parsed{f, statements}
	}
	return out, all, nil
}

// Run applies the migrations of files that are not applied yet. No error of Run
// contains the password.
func Run(ctx context.Context, cfg config.ClickHouse, password config.Secret, files fs.FS, log *slog.Logger) error {
	return migrate.Redact(run(ctx, cfg, password, files, &runner{log: log, limits: defaultLimits}), password.Reveal())
}

func run(ctx context.Context, cfg config.ClickHouse, password config.Secret, files fs.FS, r *runner) error {
	parsedFiles, all, err := load(files)
	if err != nil {
		return err
	}
	if err := check(cfg, password); err != nil {
		return err
	}
	r.database = cfg.Database
	r.journal, r.lockTable = cfg.Database+"."+journalName, cfg.Database+"."+lockName
	ctx, cancel := context.WithTimeout(ctx, r.limits.run)
	defer cancel()

	var connected atomic.Bool
	r.conn, err = clickhouse.Open(&clickhouse.Options{
		Addr: []string{cfg.Addr},
		Auth: clickhouse.Auth{Username: cfg.User, Password: password.Reveal()},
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
		if err := r.conn.Close(); err != nil {
			r.log.Warn("closing ClickHouse connections", "code", errorCode(err))
		}
	}()

	// The lock and the journal live in the database, so it comes first.
	if err := r.conn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS "+r.database); err != nil {
		return fmt.Errorf("create database %s: %w", r.database, errors.Join(err, ended(ctx, err)))
	}
	connected.Store(true)
	lock, err := r.lock(ctx)
	if err != nil {
		return err
	}
	defer lock.release(ctx)
	return r.apply(ctx, parsedFiles, all, lock)
}

// dialer makes the first handshake obey ctx. The driver does not: it would wait
// for a silent server until its own time limit. Later connections are left
// alone, since the lock is released after ctx is canceled.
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

// readJournal returns the applied migrations. A record of an unfinished one is
// an error.
func (r *runner) readJournal(ctx context.Context) ([]migrate.Record, error) {
	rows, err := r.conn.Query(ctx, `SELECT version, name, checksum, max(statement), max(statements), max(applied)
FROM `+r.journal+` GROUP BY version, name, checksum ORDER BY version, name, checksum`)
	if err != nil {
		return nil, fmt.Errorf("read the journal %s: %w", r.journal, err)
	}
	defer func() { _ = rows.Close() }()
	var records []migrate.Record
	for rows.Next() {
		var (
			version, statement, statements uint32
			name, checksum                 string
			applied                        bool
		)
		if err := rows.Scan(&version, &name, &checksum, &statement, &statements, &applied); err != nil {
			return nil, fmt.Errorf("read the journal %s: %w", r.journal, err)
		}
		if !applied {
			return nil, fmt.Errorf("migration %s stopped at statement %d of %d, and ClickHouse has no "+
				"transactions, so a part of it may be in the database. Nothing was executed now. Check that the "+
				"statement is not still running (system.processes), undo the done part by hand or make sure that "+
				"the whole file can run again, then remove the mark with: DELETE FROM %s WHERE version = %d",
				name, statement, statements, r.journal, version)
		}
		records = append(records, migrate.Record{Version: int(version), Name: name, Checksum: checksum})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the journal %s: %w", r.journal, err)
	}
	return records, nil
}

// apply runs the pending migrations with the lock held. Its error says so if
// the end of ctx is what interrupted it, at whichever query that happened.
func (r *runner) apply(ctx context.Context, files []parsed, all []migrate.File, lock *lock) (err error) {
	defer func() {
		if err == nil {
			return
		}
		if why := ended(ctx, err); why != nil && !errors.Is(err, why) {
			err = errors.Join(err, why)
		}
	}()
	err = r.conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+r.journal+` (
    version    UInt32,
    name       String,
    checksum   String,        -- sha256 of the file
    statement  UInt32,        -- the statement that was started
    statements UInt32,
    applied    Bool,          -- all statements are done
    at         DateTime64(6, 'UTC')
) ENGINE = MergeTree ORDER BY (version, at)`)
	if err != nil {
		return fmt.Errorf("create the journal %s: %w", r.journal, err)
	}
	records, err := r.readJournal(ctx)
	if err != nil {
		return err
	}
	pending, newer, err := migrate.Plan(all, records)
	if err != nil {
		return err
	}
	if len(newer) > 0 {
		r.log.Info("the database has migrations newer than this program: an older version is running",
			"unknown", strings.Join(newer, ", "))
	}
	if len(pending) == 0 {
		r.log.Info("no changes: all migrations of this program are applied", "applied", len(all))
		return nil
	}
	for _, f := range files[len(files)-len(pending):] {
		if err := r.applyOne(ctx, f, lock); err != nil {
			return err
		}
		r.log.Info("applied", "migration", f.Name, "statements", len(f.statements))
	}
	r.log.Info("migrations finished", "new", len(pending))
	return nil
}

func (r *runner) applyOne(ctx context.Context, f parsed, lock *lock) error {
	mark := func(statement int, applied bool) error {
		err := r.conn.Exec(ctx, `INSERT INTO `+r.journal+` SELECT ?, ?, ?, ?, ?, ?, now64(6, 'UTC')`,
			uint32(f.Version), f.Name, f.Checksum, uint32(statement), uint32(len(f.statements)), applied)
		if err != nil {
			return fmt.Errorf("migration %s: write the journal: %w", f.Name, err)
		}
		return nil
	}
	for i, statement := range f.statements {
		n := i + 1
		if r.beforeStatement != nil {
			r.beforeStatement(n)
		}
		if err := lock.check(ctx); err != nil {
			return fmt.Errorf("migration %s, before statement %d: %w", f.Name, n, err)
		}
		if err := mark(n, false); err != nil {
			return err
		}
		if err := r.conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("migration %s failed at statement %d of %d, the journal %s keeps the mark: %w",
				f.Name, n, len(f.statements), r.journal, err)
		}
	}
	return mark(len(f.statements), true)
}

// ended is the reason why ctx ended the query that returned err, or nil. The
// driver sets the deadline of ctx on the socket, which may fire a moment before
// ctx itself does. A socket timeout before that deadline is a time limit of the
// driver, not the end of ctx.
func ended(ctx context.Context, err error) error {
	if ctx.Err() == nil && errors.Is(err, os.ErrDeadlineExceeded) {
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
	}
	return ctx.Err()
}
