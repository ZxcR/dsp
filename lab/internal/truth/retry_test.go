package truth

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

// lossy stores the rows of the first insert and loses the confirmation; its
// look-ups may fail too. Only the goroutine of the writer calls it until Close.
type lossy struct {
	rows          []string
	inserts       int
	lookups       int
	failedLookups int
}

var errLost = errors.New("connection lost")

func (s *lossy) Insert(_ context.Context, _ string, rows []Row) error {
	for _, r := range rows {
		s.rows = append(s.rows, r.RequestID)
	}
	if s.inserts++; s.inserts == 1 {
		return errLost
	}
	return nil
}

func (s *lossy) Count(context.Context, string) (uint64, error) { return uint64(len(s.rows)), nil }

func (s *lossy) Totals(context.Context, string) (Totals, error) { return Totals{}, nil }

func (s *lossy) LastRun(context.Context) (uint64, error) { return 0, nil }

func (s *lossy) Present(_ context.Context, _ string, ids []string) (uint64, error) {
	if s.lookups++; s.lookups <= s.failedLookups {
		return 0, errLost
	}
	n := uint64(0)
	for _, id := range s.rows {
		if slices.Contains(ids, id) {
			n++
		}
	}
	return n, nil
}

// The confirmation of a batch that is not full is lost and more rows arrive
// before the next try: none is written twice.
func TestRetryOfALostConfirmation(t *testing.T) {
	for name, failedLookups := range map[string]int{"rows arrive": 0, "look-up fails": 2} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &lossy{failedLookups: failedLookups}
				w := NewWriter(s, "1", Limits{
					Batch: 100, Pending: 1000, Flush: time.Second, Retry: time.Second, Timeout: time.Second,
				}, slog.New(slog.DiscardHandler))
				add := func(from, to int) {
					for i := from; i < to; i++ {
						w.Add(Row{RequestID: strconv.Itoa(i)})
					}
				}
				add(0, 5)
				<-time.After(1500 * time.Millisecond) // the first insert has failed
				add(5, 8)
				<-time.After(10 * time.Second)
				report := w.Close(t.Context())
				if report.Added != 8 || report.InTable != 8 || report.Written != 8 {
					t.Errorf("%+v", report)
				}
				if report.Failures != uint64(1+failedLookups) {
					t.Error("failures", report.Failures)
				}
			})
		})
	}
}
