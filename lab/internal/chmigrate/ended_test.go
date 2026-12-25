package chmigrate

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// applyConn fails the call whose query has fail, after skip such calls.
type applyConn struct {
	driver.Conn
	fail string
	skip int
}

func (c *applyConn) answer(query string) error {
	if !strings.Contains(query, c.fail) {
		return nil
	}
	if c.skip--; c.skip >= 0 {
		return nil
	}
	return socketTimeout
}

func (c *applyConn) Exec(_ context.Context, query string, _ ...any) error { return c.answer(query) }

func (c *applyConn) Query(_ context.Context, query string, _ ...any) (driver.Rows, error) {
	if err := c.answer(query); err != nil {
		return nil, err
	}
	if strings.Contains(query, "system.tables") {
		return &aliveHolder{}, nil // its holder is "other"
	}
	return &noRows{}, nil
}

type noRows struct{ driver.Rows }

func (noRows) Next() bool   { return false }
func (noRows) Err() error   { return nil }
func (noRows) Close() error { return nil }

// After limits.run the socket may fire before the context does: the check of the
// lock and every call of the journal still report the deadline and not the
// network.
func TestJournalAfterTheDeadline(t *testing.T) {
	all, err := load(files(tableC))
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		fail string
		skip int
	}{
		"create the journal": {fail: "CREATE TABLE IF NOT EXISTS"},
		"read the journal":   {fail: "GROUP BY version"},
		"check the lock":     {fail: "system.tables"},
		"mark a statement":   {fail: "INSERT INTO " + journal},
		"mark as applied":    {fail: "INSERT INTO " + journal, skip: 1},
		"the statement":      {fail: "truth.c"},
	} {
		for late, ctx := range map[bool]context.Context{true: lateContext{context.Background()}, false: context.Background()} {
			r := &runner{conn: &applyConn{fail: c.fail, skip: c.skip}, log: slog.New(slog.DiscardHandler),
				limits: testLimits(), now: time.Now}
			err := r.apply(ctx, all, &lock{r: r, owner: "other"})
			if !errors.Is(err, socketTimeout) || errors.Is(err, context.DeadlineExceeded) != late {
				t.Errorf("%s, after the deadline %v: %v", name, late, err)
			}
		}
	}
}
