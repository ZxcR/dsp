package chmigrate

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// socketTimeout is what the driver returns when a deadline of the socket fires.
var socketTimeout = &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}

// fakeConn answers the queries of lock() without a server. Call number i of
// CREATE TABLE returns execs[i], call i of the read of the holder queries[i].
// Past the end the table exists and its holder is alive.
type fakeConn struct {
	driver.Conn
	execs, queries []error
}

func next(script *[]error, otherwise error) error {
	if len(*script) == 0 {
		return otherwise
	}
	err := (*script)[0]
	*script = (*script)[1:]
	return err
}

func (c *fakeConn) Exec(context.Context, string, ...any) error {
	return next(&c.execs, &clickhouse.Exception{Code: codeTableExists})
}

func (c *fakeConn) Query(context.Context, string, ...any) (driver.Rows, error) {
	if err := next(&c.queries, nil); err != nil {
		return nil, err
	}
	return &aliveHolder{}, nil
}

type aliveHolder struct {
	driver.Rows
	read bool
}

func (r *aliveHolder) Next() bool {
	first := !r.read
	r.read = true
	return first
}

func (r *aliveHolder) Scan(dest ...any) error {
	*dest[0].(*string), *dest[1].(*int64) = "other", 0
	return nil
}

func (r *aliveHolder) Err() error   { return nil }
func (r *aliveHolder) Close() error { return nil }

// lateContext is the moment the driver makes possible: the deadline has passed
// and the socket has fired, but the context has not noticed yet.
type lateContext struct{ context.Context }

func (lateContext) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func waitLock(ctx context.Context, conn *fakeConn, wait time.Duration) error {
	r := &runner{conn: conn, log: slog.New(slog.DiscardHandler), limits: testLimits()}
	r.limits.lockWait, r.limits.lockPoll = wait, time.Millisecond
	_, err := r.lock(ctx)
	return err
}

// The socket may fire before the context does: every way out of lock() still
// reports the deadline.
func TestSocketFiresBeforeTheContext(t *testing.T) {
	exists := &clickhouse.Exception{Code: codeTableExists}
	for _, tc := range []struct {
		name    string
		conn    fakeConn
		waiting bool // another run was seen, so the error names it
	}{
		{"the first create", fakeConn{execs: []error{socketTimeout}}, false},
		{"a create while waiting", fakeConn{execs: []error{exists, socketTimeout}}, true},
		{"the first read of the holder", fakeConn{queries: []error{socketTimeout}}, false},
		{"a read while waiting", fakeConn{queries: []error{nil, socketTimeout}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := waitLock(lateContext{context.Background()}, &tc.conn, time.Hour)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("not a deadline: %v", err)
			}
			if strings.Contains(err.Error(), "still running") != tc.waiting || strings.Contains(err.Error(), "%!") {
				t.Errorf("error %q", err)
			}
		})
	}
}

// A time limit of the connection itself is not the deadline of ctx.
func TestTimeoutOfTheConnectionStays(t *testing.T) {
	far, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	for name, ctx := range map[string]context.Context{"a far deadline": far, "no deadline": context.Background()} {
		if got := ended(ctx, socketTimeout); got != nil {
			t.Errorf("%s: ended gives %v", name, got)
		}
	}
	err := waitLock(far, &fakeConn{execs: []error{socketTimeout}}, 2*time.Hour)
	if !errors.Is(err, socketTimeout) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("want the error of the socket, got %v", err)
	}
}

func TestCancelStaysCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for name, conn := range map[string]*fakeConn{
		"create": {execs: []error{socketTimeout}},
		"read":   {queries: []error{socketTimeout}},
		"wait":   {},
	} {
		err := waitLock(ctx, conn, time.Hour)
		if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The wait for a live holder ends after lockWait, on the clock of synctest.
func TestWaitEndsAfterLockWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := waitLock(t.Context(), &fakeConn{}, 6*time.Second)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "still running") {
			t.Errorf("%v", err)
		}
		if waited := time.Since(start); waited != 6*time.Second {
			t.Errorf("waited %s", waited)
		}
	})
}
