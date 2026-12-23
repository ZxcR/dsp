// Package pgmigrate applies the migrations of a service to its PostgreSQL
// database. Each file runs in one transaction together with its journal record,
// so a failed file leaves nothing behind. An advisory lock keeps two runs apart.
package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate"
)

const (
	journal       = "public.schema_migrations"
	createJournal = `CREATE TABLE IF NOT EXISTS ` + journal + ` (
    version    integer     PRIMARY KEY,
    name       text        NOT NULL,
    checksum   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)`

	// savepoint stands before the statements of a file. It is gone if the file
	// has ended the transaction, even if it has begun another one.
	savepoint = "dsp_migration"

	// lockKey is the advisory lock of migrations, one per database.
	lockKey int64 = 0x6473706d6967 // "dspmig"

	lockNotAvailable = "55P03"
)

type limits struct {
	run      time.Duration // the whole run
	lockWait time.Duration // waiting for another run
}

var defaultLimits = limits{run: 5 * time.Minute, lockWait: 2 * time.Minute}

// Run applies the migrations of files that are not applied yet. No error of Run
// contains the password.
func Run(ctx context.Context, cfg config.Postgres, password config.Secret, files fs.FS, log *slog.Logger) error {
	return migrate.Redact(run(ctx, cfg, password, files, log, defaultLimits), password.Reveal())
}

func connConfig(cfg config.Postgres, password config.Secret) (*pgx.ConnConfig, error) {
	var unset []string
	for _, v := range []struct{ name, value string }{
		{"DSP_POSTGRES_ADDR", cfg.Addr},
		{"DSP_POSTGRES_USER", cfg.User},
		{"DSP_POSTGRES_DATABASE", cfg.Database},
		{"DSP_POSTGRES_PASSWORD", password.Reveal()},
	} {
		if v.value == "" {
			unset = append(unset, v.name)
		}
	}
	if len(unset) > 0 {
		return nil, fmt.Errorf("settings are not set: %s", strings.Join(unset, ", "))
	}
	host, portText, err := net.SplitHostPort(cfg.Addr)
	port, perr := strconv.ParseUint(portText, 10, 16)
	if err != nil || perr != nil || host == "" || port == 0 {
		return nil, errors.New("DSP_POSTGRES_ADDR: want host:port")
	}
	// The values are set as fields: a connection string would need quoting and
	// could end up in the text of a parse error.
	c, err := pgx.ParseConfig("sslmode=disable")
	if err != nil {
		return nil, fmt.Errorf("PostgreSQL settings: %w", err)
	}
	c.Host, c.Port = host, uint16(port)
	c.User, c.Password, c.Database = cfg.User, password.Reveal(), cfg.Database
	c.Fallbacks = nil
	c.ConnectTimeout = 10 * time.Second
	c.RuntimeParams["application_name"] = "dsp-migrate"
	return c, nil
}

func run(ctx context.Context, cfg config.Postgres, password config.Secret, files fs.FS, log *slog.Logger, lim limits) error {
	all, err := migrate.Load(files)
	if err != nil {
		return err
	}
	connCfg, err := connConfig(cfg, password)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, lim.run)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, connCfg)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	// Closing the connection releases the lock.
	defer closeConn(ctx, conn, log)

	if err := lock(ctx, conn, log, lim.lockWait); err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, createJournal); err != nil {
		return fmt.Errorf("create the journal %s: %w", journal, err)
	}
	records, err := readJournal(ctx, conn)
	if err != nil {
		return err
	}
	pending, newer, err := migrate.Plan(all, records)
	if err != nil {
		return err
	}
	if len(newer) > 0 {
		log.Info("the database has migrations newer than this program: an older version is running",
			"unknown", strings.Join(newer, ", "))
	}
	if len(pending) == 0 {
		log.Info("no changes: all migrations of this program are applied", "applied", len(all))
		return nil
	}
	for _, f := range pending {
		if err := apply(ctx, conn, f); err != nil {
			return err
		}
		log.Info("applied", "migration", f.Name)
	}
	log.Info("migrations finished", "new", len(pending))
	return nil
}

func closeConn(ctx context.Context, conn *pgx.Conn, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if !conn.IsClosed() {
		if err := conn.Close(ctx); err != nil {
			log.Warn("closing the PostgreSQL connection", "error", err.Error())
		}
	}
	// A connection broken by a canceled context is closed in the background.
	select {
	case <-conn.PgConn().CleanupDone():
	case <-ctx.Done():
	}
}

func lock(ctx context.Context, conn *pgx.Conn, log *slog.Logger, wait time.Duration) error {
	var got bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", lockKey).Scan(&got); err != nil {
		return fmt.Errorf("take the migration lock: %w", err)
	}
	if got {
		return nil
	}
	log.Info("waiting for the lock held by another migrate")
	// The server waits, but not longer than lock_timeout.
	if _, err := conn.Exec(ctx, "SET lock_timeout = "+strconv.FormatInt(wait.Milliseconds(), 10)); err != nil {
		return fmt.Errorf("set lock_timeout: %w", err)
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable {
			return fmt.Errorf("gave up waiting for the migration lock after %s, another migrate is still running: %w",
				wait, err)
		}
		return fmt.Errorf("take the migration lock: %w", err)
	}
	if _, err := conn.Exec(ctx, "RESET lock_timeout"); err != nil {
		return fmt.Errorf("reset lock_timeout: %w", err)
	}
	return nil
}

func readJournal(ctx context.Context, conn *pgx.Conn) ([]migrate.Record, error) {
	rows, err := conn.Query(ctx, "SELECT version, name, checksum FROM "+journal+" ORDER BY version")
	if err != nil {
		return nil, fmt.Errorf("read the journal %s: %w", journal, err)
	}
	records, err := pgx.CollectRows(rows, pgx.RowToStructByPos[migrate.Record])
	if err != nil {
		return nil, fmt.Errorf("read the journal %s: %w", journal, err)
	}
	return records, nil
}

func apply(ctx context.Context, conn *pgx.Conn, f migrate.File) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("migration %s: begin: %w", f.Name, err)
	}
	// After Commit this does nothing. A failed rollback closes the connection,
	// and the server rolls back by itself.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if _, err := tx.Exec(ctx, "SAVEPOINT "+savepoint); err != nil {
		return fmt.Errorf("migration %s: %w", f.Name, err)
	}
	// Without arguments the whole file is sent at once and the server splits it.
	if _, err := tx.Exec(ctx, f.SQL); err != nil {
		// Nothing is left only if the transaction is still ours.
		outcome := "nothing of this file was applied"
		if _, rerr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rerr != nil {
			outcome = "the file may have ended the transaction by itself or the connection is lost, " +
				"so check what the file has left in the database"
		}
		return fmt.Errorf("migration %s failed%s, %s: %w", f.Name, atLine(f.SQL, err), outcome, err)
	}
	if _, err := tx.Exec(ctx, "RELEASE SAVEPOINT "+savepoint); err != nil {
		return fmt.Errorf("migration %s ends the transaction by itself (COMMIT or ROLLBACK): "+
			"remove it and check what the file has left in the database: %w", f.Name, err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO "+journal+" (version, name, checksum) VALUES ($1, $2, $3)",
		f.Version, f.Name, f.Checksum); err != nil {
		return fmt.Errorf("migration %s: write the journal: %w", f.Name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("migration %s: commit: %w", f.Name, err)
	}
	return nil
}

// atLine names the line of the file the server points at, if it does.
func atLine(sql string, err error) string {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Position <= 0 {
		return ""
	}
	// Position counts characters from 1, not bytes.
	i, n := 0, int(pgErr.Position)-1
	for ; n > 0 && i < len(sql); n-- {
		_, size := utf8.DecodeRuneInString(sql[i:])
		i += size
	}
	return " at line " + strconv.Itoa(strings.Count(sql[:i], "\n")+1)
}
