package chmigrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// socketOnly is a context whose deadline reaches the sockets of the driver but
// never the context itself: after expire it stays in the moment when the socket
// has fired and Err is still nil.
type socketOnly struct {
	context.Context
	deadline atomic.Pointer[time.Time]
}

func newSocketOnly(parent context.Context) *socketOnly {
	c := &socketOnly{Context: context.WithoutCancel(parent)}
	later := time.Now().Add(time.Hour)
	c.deadline.Store(&later)
	return c
}

func (c *socketOnly) Deadline() (time.Time, bool) { return *c.deadline.Load(), true }

func (c *socketOnly) expire() {
	past := time.Now().Add(-time.Second)
	c.deadline.Store(&past)
}

// beyond are limits whose own timers fire after the deadline of socketOnly, so
// that the derived contexts keep that deadline.
func beyond() limits {
	lim := testLimits()
	lim.run, lim.lockWait = 3*time.Hour, 2*time.Hour
	return lim
}

// The queries of lock: it asks to create the table, then reads the holder.
const (
	createCall = "create"
	readCall   = "read"
)

// hookConn calls before ahead of the n-th query of a kind; an error of before
// is the answer to it.
type hookConn struct {
	driver.Conn
	calls  map[string]int
	before func(call string, n int) error
}

func (c *hookConn) hook(call string) error {
	c.calls[call]++
	return c.before(call, c.calls[call])
}

func (c *hookConn) Exec(ctx context.Context, query string, args ...any) error {
	if strings.HasPrefix(query, "CREATE TABLE") {
		if err := c.hook(createCall); err != nil {
			return err
		}
	}
	return c.Conn.Exec(ctx, query, args...)
}

func (c *hookConn) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	if err := c.hook(readCall); err != nil {
		return nil, err
	}
	return c.Conn.Query(ctx, query, args...)
}

// heldServer answers as a server where another run holds the lock.
type heldServer struct{ driver.Conn }

func (heldServer) Exec(context.Context, string, ...any) error {
	return &clickhouse.Exception{Code: codeTableExists}
}

func (heldServer) Query(context.Context, string, ...any) (driver.Rows, error) {
	return &holderRow{}, nil
}

type holderRow struct {
	driver.Rows
	read bool
}

func (r *holderRow) Next() bool {
	defer func() { r.read = true }()
	return !r.read
}

func (r *holderRow) Scan(dest ...any) error {
	*dest[0].(*string), *dest[1].(*int64) = "other", 0
	return nil
}

func (*holderRow) Err() error   { return nil }
func (*holderRow) Close() error { return nil }

func testRunner(conn driver.Conn, lim limits) *runner {
	return &runner{
		conn: conn, log: slog.New(slog.DiscardHandler), limits: lim,
		database: "analytics", lockTable: "analytics." + lockName,
	}
}

// Every query of lock can be the one that the end of the time interrupts. Before
// the second create the run already knows that another one holds the lock.
var interrupted = []struct {
	name    string
	call    string
	n       int
	waiting bool
}{
	{"first create", createCall, 1, false},
	{"first read", readCall, 1, false},
	{"create while waiting", createCall, 2, true},
	{"read while waiting", readCall, 2, true},
}

func wantStillRunning(t *testing.T, err error, waiting bool) {
	t.Helper()
	if got := strings.Contains(err.Error(), "another migrate is still running"); got != waiting {
		t.Errorf("says that another migrate runs: %v, want %v: %v", got, waiting, err)
	}
}

func TestLockQueryEnded(t *testing.T) {
	socket := fmt.Errorf("read: %w", os.ErrDeadlineExceeded)
	broken := errors.New("broken")
	for _, q := range interrupted {
		for name, tc := range map[string]struct {
			fail        error
			expired     bool // the deadline of ctx has passed, Err is still nil
			cancel      bool
			want, never error
		}{
			"socket deadline before that of ctx": {fail: socket, expired: true, want: context.DeadlineExceeded},
			// A time limit of the driver itself, such as that of a connection.
			"socket timeout long before the deadline": {fail: socket, want: socket, never: context.DeadlineExceeded},
			"canceled":        {fail: socket, cancel: true, want: context.Canceled, never: context.DeadlineExceeded},
			"another failure": {fail: broken, want: broken, never: context.DeadlineExceeded},
		} {
			t.Run(q.name+", "+name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				lim := testLimits()
				expire := func() {}
				if tc.expired {
					early := newSocketOnly(t.Context())
					ctx, lim, expire = early, beyond(), early.expire
				}
				conn := &hookConn{Conn: heldServer{}, calls: map[string]int{}}
				conn.before = func(call string, n int) error {
					if call != q.call || n != q.n {
						return nil
					}
					expire()
					if tc.cancel {
						cancel()
					}
					return tc.fail
				}
				l, err := testRunner(conn, lim).lock(ctx)
				if l != nil || !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
				if !errors.Is(err, tc.fail) {
					t.Errorf("the error of the query is lost: %v", err)
				}
				if tc.never != nil && errors.Is(err, tc.never) {
					t.Errorf("%v must not be %v", err, tc.never)
				}
				wantStillRunning(t, err, q.waiting && (tc.expired || tc.cancel))
			})
		}
	}
}

// The wait for the lock is bounded by lockWait.
func TestLockWaitEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := testRunner(heldServer{}, defaultLimits).lock(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		wantStillRunning(t, err, true)
		if took := time.Since(start); took != defaultLimits.lockWait {
			t.Errorf("waited %s", took)
		}
	})
}

// The same with the errors of the real driver: its socket fires while ctx is
// still alive.
func TestLockSocketDeadline(t *testing.T) {
	conn := server(t)
	run1(t, conn, "CREATE DATABASE analytics")
	run1(t, conn, "CREATE TABLE analytics.migration_lock (at DateTime64(3, 'UTC')) ENGINE = Memory COMMENT 'other'")
	for _, q := range interrupted {
		t.Run(q.name, func(t *testing.T) {
			ctx := newSocketOnly(t.Context())
			hooked := &hookConn{Conn: connect(t, "analytics", analyticsPassword), calls: map[string]int{}}
			hooked.before = func(call string, n int) error {
				if call == q.call && n == q.n {
					ctx.expire()
				}
				return nil
			}
			l, err := testRunner(hooked, beyond()).lock(ctx)
			if ctx.Err() != nil {
				t.Fatalf("ctx ended by itself: %v", ctx.Err())
			}
			if l != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got %v", err)
			}
			wantStillRunning(t, err, q.waiting)
		})
	}
}

// expiringConn expires ctx ahead of its at-th query.
type expiringConn struct {
	driver.Conn
	ctx       *socketOnly
	calls, at int
}

func (c *expiringConn) count() {
	if c.calls++; c.calls == c.at {
		c.ctx.expire()
	}
}

func (c *expiringConn) Exec(ctx context.Context, query string, args ...any) error {
	c.count()
	return c.Conn.Exec(ctx, query, args...)
}

func (c *expiringConn) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	c.count()
	return c.Conn.Query(ctx, query, args...)
}

// The time of the run may end at any query of apply.
func TestTimeLimitAtEveryQuery(t *testing.T) {
	conn := server(t)
	files, all, err := load(sqlFiles(map[string]string{"0001_a.sql": "CREATE TABLE analytics.a (x Int8) ENGINE = Memory;"}))
	if err != nil {
		t.Fatal(err)
	}
	queries := []string{
		"create the journal", "read the journal", "check the lock",
		"mark the start", "statement", "mark the end",
	}
	for i, name := range queries {
		t.Run(name, func(t *testing.T) {
			run1(t, conn, "DROP DATABASE IF EXISTS analytics SYNC")
			run1(t, conn, "CREATE DATABASE analytics")
			run1(t, conn, "CREATE TABLE analytics.migration_lock (at DateTime64(3, 'UTC')) ENGINE = Memory COMMENT 'me'")
			ctx := newSocketOnly(t.Context())
			expiring := &expiringConn{Conn: connect(t, "analytics", analyticsPassword), ctx: ctx, at: i + 1}
			r := testRunner(expiring, testLimits())
			r.journal = "analytics." + journalName
			err := r.apply(ctx, files, all, &lock{r: r, owner: "me"})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got %v", err)
			}
			if expiring.calls != i+1 {
				t.Errorf("%d queries, want to stop at the %d-th", expiring.calls, i+1)
			}
		})
	}
}
