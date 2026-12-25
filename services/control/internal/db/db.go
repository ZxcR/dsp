// Package db is how control reaches its database.
package db

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/puddle/v2"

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

// Unavailable reports that the database cannot be reached or did not answer in
// time: a later attempt may succeed. Everything else, a damaged row, a mistake
// of the code or a fault of the file storage, is not that.
func Unavailable(err error) bool {
	var pg *pgconn.PgError
	var connect *pgconn.ConnectError
	var network *net.OpError
	switch {
	case errors.As(err, &connect):
		return true
	case errors.As(err, &pg):
		// Connection, resources, the server is stopping or canceled the query.
		return strings.HasPrefix(pg.Code, "08") || strings.HasPrefix(pg.Code, "53") || strings.HasPrefix(pg.Code, "57")
	}
	// Not the interface net.Error: the error numbers of files satisfy it too.
	return errors.As(err, &network) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, puddle.ErrClosedPool) || pgconn.SafeToRetry(err) || pgconn.Timeout(err)
}

type step struct {
	name string
	err  error
}

func (s *step) Error() string { return s.name + ": " + s.err.Error() }
func (s *step) Unwrap() error { return s.err }

// Step names what was being done when err happened. The name is a constant of
// the code: unlike the text of err it goes to the log.
func Step(name string, err error) error { return &step{name, err} }

// Cause describes err for the log. The texts of errors may quote the values of a
// query, which must not be logged (TZ 4, I9): only the steps and the kind are
// kept.
func Cause(err error) string {
	var parts []string
	last := err
	for e := err; e != nil; e = errors.Unwrap(e) {
		if s, ok := e.(*step); ok {
			parts = append(parts, s.name)
		}
		last = e
	}
	return strings.Join(append(parts, kind(err, last)), ": ")
}

func kind(err, last error) string {
	var pg *pgconn.PgError
	var path *fs.PathError
	var link *os.LinkError
	var network *net.OpError
	var connect *pgconn.ConnectError
	var column pgx.ScanArgError
	var value *json.SemanticError
	switch {
	case errors.As(err, &pg):
		return strings.TrimSpace(fmt.Sprintf("postgres %s %s %s", pg.Code, pg.TableName, pg.ConstraintName))
	case errors.As(err, &path):
		return "files: " + path.Op + ": " + path.Err.Error()
	case errors.As(err, &link):
		return "files: " + link.Op + ": " + link.Err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &connect), errors.As(err, &network):
		return "database unreachable"
	case errors.As(err, &column):
		return "cannot read the column " + column.FieldName
	case errors.As(err, &value):
		return "wrong JSON at " + strconv.Quote(string(value.JSONPointer))
	}
	return fmt.Sprintf("%T", last)
}
