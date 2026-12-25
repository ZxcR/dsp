// Package truth writes truth.auctions: what really happened at the exchange.
// No row is lost silently: a failed write is counted, tried again, and at the
// end the table is counted against what was added.
package truth

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"dsp-lab/lab/internal/auction"
)

// Outcomes, the values of the column outcome.
const (
	Timeout = auction.Timeout
	Nobid   = auction.Nobid
	Invalid = auction.Invalid
	Lost    = auction.Lost
	Won     = auction.Won
)

// NoBidID is bid_id of a row without a bid.
const NoBidID = "00000000-0000-0000-0000-000000000000"

// Row is one row of truth.auctions. The run is told to the Store apart.
//
// This package is not in moneyPackages of tools/repocheck although a row holds
// money: it also holds the true probabilities in float32. The amounts are of
// auction.Money, made in a package that is checked, and are only carried here.
type Row struct {
	SentAt     time.Time
	RequestID  string
	Outcome    string
	LatencyUs  uint32 // from the moment of the schedule
	BidID      string
	CampaignID uint32
	auction.Money
	CompetitorMu       float32
	CompetitorSigma    float32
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
	// Totals sums up the rows of the run.
	Totals(ctx context.Context, runID string) (Totals, error)
	// LastRun is the largest run_id that is a number, 0 if there is none.
	LastRun(ctx context.Context) (uint64, error)
}

// Totals are the rows of one run. The spend is what the market charged: the
// clear price of the rows that were won, and of no other row (an invalid one
// holds what the DSP sent).
type Totals struct {
	Rows        uint64 `json:"rows"`
	Won         uint64 `json:"won"`
	Invalid     uint64 `json:"invalid"`
	Timeout     uint64 `json:"timeout"`
	SpendMicros int64  `json:"spend_micros"`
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
	// unsure is the size of the batch at the head of pending whose write
	// failed: it may be in the table all the same. 0 if there is none.
	unsure int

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
	closing := false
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
		if !w.write(batch) {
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
// goroutine of the writer removes them. A batch that failed is taken again as it
// was, without the rows that came after it: only then can it be looked up.
func (w *Writer) batch() []Row {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := w.unsure
	if n == 0 {
		n = min(len(w.pending), w.limits.Batch)
	}
	return w.pending[:n:n]
}

// write sends one batch and drops it from the pending rows if it is in the
// table. After a failure it first looks whether the rows got there after all,
// and sends nothing until it knows.
func (w *Writer) write(batch []Row) bool {
	ctx, cancel := context.WithTimeout(w.ctx, w.limits.Timeout)
	defer cancel()
	w.mu.Lock()
	again := w.unsure > 0
	w.mu.Unlock()
	there := false
	if again {
		ids := make([]string, len(batch))
		for i := range batch {
			ids[i] = batch[i].RequestID
		}
		n, err := w.store.Present(ctx, w.runID, ids)
		if err != nil {
			return w.failed(batch, err)
		}
		// One insert is all or none. Were it not so, sending the batch again
		// would double rows; the count at the end tells what is missing.
		there = n > 0
	}
	if !there {
		if err := w.store.Insert(ctx, w.runID, batch); err != nil {
			return w.failed(batch, err)
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.unsure = 0
	w.report.Written += uint64(len(batch))
	w.pending = append(w.pending[:0], w.pending[len(batch):]...)
	return true
}

// failed counts a failure and keeps the batch as it is.
func (w *Writer) failed(batch []Row, err error) bool {
	w.mu.Lock()
	w.unsure = len(batch)
	w.report.Failures++
	w.report.Error = err.Error()
	failures, waiting := w.report.Failures, len(w.pending)
	w.mu.Unlock()
	w.log.Error("writing truth.auctions failed", "run_id", w.runID, "error", err.Error(),
		"failures", failures, "rows_waiting", waiting)
	return false
}
