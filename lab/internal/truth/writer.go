// Package truth writes truth.auctions: what really happened at the exchange.
// No row is lost silently: a failed write is counted, tried again, and at the
// end the table is counted against what was added.
package truth

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Outcomes, the values of the column outcome.
const (
	Timeout = "timeout"
	Nobid   = "nobid"
	Invalid = "invalid"
	Lost    = "lost"
	Won     = "won"
)

// NoBidID is bid_id of a row without a bid.
const NoBidID = "00000000-0000-0000-0000-000000000000"

// Row is one row of truth.auctions. The run is told to the Store apart.
type Row struct {
	SentAt             time.Time
	RequestID          string
	Outcome            string
	LatencyUs          uint32 // from the moment of the schedule
	BidID              string
	CampaignID         uint32
	BidPriceMicros     int64
	CompetitorMicros   int64
	FloorMicros        int64
	CompetitorMu       float32
	CompetitorSigma    float32
	ClearPriceMicros   int64
	Billed             uint8
	Clicked, Converted uint8
	TrueCTR, TrueCVR   float32
}

// Store is the table.
type Store interface {
	// Insert writes the rows as one block: all or none.
	Insert(ctx context.Context, runID string, rows []Row) error
	// Count is the number of rows of the run.
	Count(ctx context.Context, runID string) (uint64, error)
	// Present is how many rows of the run have one of the requests.
	Present(ctx context.Context, runID string, requestIDs []string) (uint64, error)
}

// Limits of a Writer.
type Limits struct {
	Batch   int           // rows in one insert
	Pending int           // rows held while the store fails; more are dropped and counted
	Flush   time.Duration // how long a row waits for its batch
	Retry   time.Duration // pause after a failure
	Timeout time.Duration // of one call of the store
}

// DefaultLimits of a run. Batch keeps the query of Present below the default
// max_query_size; Pending holds about 50 s at 10000 requests a second.
var DefaultLimits = Limits{
	Batch: 5000, Pending: 500_000, Flush: time.Second, Retry: time.Second, Timeout: 10 * time.Second,
}

// Report is what became of the rows of a run.
type Report struct {
	Added    uint64 `json:"rows_expected"`
	Written  uint64 `json:"rows_written"`
	InTable  uint64 `json:"rows_in_table"`
	Counted  bool   `json:"table_counted"`
	Failures uint64 `json:"write_failures"`
	Dropped  uint64 `json:"rows_dropped"`
	Error    string `json:"last_error,omitempty"`
}

// Problem says why the table cannot be trusted, "" if it can.
func (r Report) Problem() string {
	switch {
	case !r.Counted:
		return "truth.auctions could not be counted"
	case r.InTable != r.Added:
		return "truth.auctions does not have one row for each request"
	case r.Failures > 0:
		return "writing truth.auctions failed during the run"
	}
	return ""
}

// Writer collects rows and writes them from its own goroutine. Add never waits
// for the store.
type Writer struct {
	store  Store
	runID  string
	limits Limits
	log    *slog.Logger

	mu      sync.Mutex
	pending []Row
	report  Report

	full    chan struct{} // a batch is ready
	closing chan struct{}
	done    chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
}

// NewWriter starts the writer of a run; Close stops it.
func NewWriter(store Store, runID string, limits Limits, log *slog.Logger) *Writer {
	ctx, cancel := context.WithCancel(context.Background())
	w := &Writer{
		store: store, runID: runID, limits: limits, log: log,
		full: make(chan struct{}, 1), closing: make(chan struct{}), done: make(chan struct{}),
		ctx: ctx, cancel: cancel,
	}
	go w.work()
	return w
}

// Add takes a row. It may be called from many goroutines, not after Close.
func (w *Writer) Add(r Row) {
	w.mu.Lock()
	w.report.Added++
	if len(w.pending) >= w.limits.Pending {
		w.report.Dropped++
	} else {
		w.pending = append(w.pending, r)
	}
	ready := len(w.pending) >= w.limits.Batch
	w.mu.Unlock()
	if ready {
		select {
		case w.full <- struct{}{}:
		default:
		}
	}
}

// Close writes what is left, trying again until ctx ends, then counts the
// table.
func (w *Writer) Close(ctx context.Context) Report {
	stop := context.AfterFunc(ctx, w.cancel)
	close(w.closing)
	<-w.done
	stop()
	w.cancel()

	w.mu.Lock()
	report := w.report
	w.mu.Unlock()
	// Shorter than a write: a stopping process has 30 s in all.
	countCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.limits.Timeout/2)
	defer cancel()
	n, err := w.store.Count(countCtx, w.runID)
	if err != nil {
		report.Error = err.Error()
		w.log.Error("counting truth.auctions failed", "run_id", w.runID, "error", err.Error())
		return report
	}
	report.InTable, report.Counted = n, true
	return report
}

func (w *Writer) work() {
	defer close(w.done)
	timer := time.NewTimer(w.limits.Flush)
	defer timer.Stop()
	closing, failed := false, false
	for {
		if !closing && !w.batchReady() {
			select {
			case <-w.full:
			case <-timer.C:
			case <-w.closing:
				closing = true
			}
		}
		timer.Reset(w.limits.Flush)
		batch := w.batch()
		if len(batch) == 0 {
			if closing {
				return
			}
			continue
		}
		failed = !w.write(batch, failed)
		if failed {
			// The pause also keeps a full batch from spinning.
			select {
			case <-time.After(w.limits.Retry):
			case <-w.ctx.Done():
			}
		}
		if w.ctx.Err() != nil {
			return // the time of Close is over: the count will show the loss
		}
	}
}

func (w *Writer) batchReady() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.pending) >= w.limits.Batch
}

// batch is the oldest rows. Add only appends behind them, and only the
// goroutine of the writer removes them.
func (w *Writer) batch() []Row {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := min(len(w.pending), w.limits.Batch)
	return w.pending[:n:n]
}

// write sends one batch and drops it from the pending rows if it is in the
// table. After a failure it first looks whether the rows got there after all.
func (w *Writer) write(batch []Row, again bool) bool {
	ctx, cancel := context.WithTimeout(w.ctx, w.limits.Timeout)
	defer cancel()
	there := false
	if again {
		ids := make([]string, len(batch))
		for i := range batch {
			ids[i] = batch[i].RequestID
		}
		n, err := w.store.Present(ctx, w.runID, ids)
		there = err == nil && n == uint64(len(batch))
	}
	if !there {
		if err := w.store.Insert(ctx, w.runID, batch); err != nil {
			w.mu.Lock()
			w.report.Failures++
			w.report.Error = err.Error()
			failures, waiting := w.report.Failures, len(w.pending)
			w.mu.Unlock()
			w.log.Error("writing truth.auctions failed", "run_id", w.runID, "error", err.Error(),
				"failures", failures, "rows_waiting", waiting)
			return false
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.report.Written += uint64(len(batch))
	w.pending = append(w.pending[:0], w.pending[len(batch):]...)
	return true
}
