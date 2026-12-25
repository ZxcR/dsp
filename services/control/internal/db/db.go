// Package db is how control reaches its database.
package db

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"dsp-lab/platform/config"
)

const connectTimeout = 5 * time.Second

// Querier is a pool or a transaction.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Open returns a pool. It does not connect: a database that is down is found by
// the first query. A connection whose query was canceled by its context is
// closed by pgx and does not return to the pool.
func Open(ctx context.Context, cfg config.Postgres, password config.Secret) (*pgxpool.Pool, error) {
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
	c, err := pgxpool.ParseConfig("sslmode=disable")
	if err != nil {
		return nil, fmt.Errorf("PostgreSQL settings: %w", err)
	}
	cc := c.ConnConfig
	cc.Host, cc.Port = host, uint16(port)
	cc.User, cc.Password, cc.Database = cfg.User, password.Reveal(), cfg.Database
	cc.Fallbacks = nil
	cc.ConnectTimeout = connectTimeout
	cc.RuntimeParams["application_name"] = "dsp-control"
	return pgxpool.NewWithConfig(ctx, c)
}

// Unavailable reports that err is a fault that a later attempt may not meet: the
// database is down, out of resources, restarting or has refused a transaction
// for the sake of another one. It says nothing about errors of files.
func Unavailable(err error) bool {
	var path *fs.PathError
	if errors.As(err, &path) {
		return false
	}
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || len(pg.Code) < 2 {
		return true // no answer of the server: the network or a deadline
	}
	switch pg.Code[:2] {
	case "08", "40", "53", "57", "58":
		return true
	}
	return false
}

// Cause describes err for the log. The texts of errors may quote the values of a
// query, which must not be logged (TZ 4, I9), so only the kind is kept.
func Cause(err error) string {
	var pg *pgconn.PgError
	var path *fs.PathError
	var network net.Error
	var connect *pgconn.ConnectError
	switch {
	case errors.As(err, &pg):
		return strings.TrimSpace(fmt.Sprintf("postgres %s %s %s", pg.Code, pg.TableName, pg.ConstraintName))
	case errors.As(err, &path):
		return "files: " + path.Op + ": " + path.Err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &connect), errors.As(err, &network):
		return "database unreachable"
	}
	// The type of the first error of the chain.
	for inner := errors.Unwrap(err); inner != nil; inner = errors.Unwrap(err) {
		err = inner
	}
	return fmt.Sprintf("%T", err)
}
