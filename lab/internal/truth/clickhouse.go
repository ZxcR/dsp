package truth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"dsp-lab/lab/internal/chmigrate"
)

// ClickHouse is the Store of truth.auctions.
type ClickHouse struct {
	conn     driver.Conn
	password string
}

// Open makes the client; it connects at the first call. The insert is
// synchronous: a confirmed row is in the table.
func Open(cfg chmigrate.Config) (*ClickHouse, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:         []string{cfg.Addr},
		Auth:         clickhouse.Auth{Username: cfg.User, Password: cfg.Password},
		DialTimeout:  5 * time.Second,
		MaxOpenConns: 2,
		MaxIdleConns: 2,
		Settings:     clickhouse.Settings{"async_insert": 0},
		Compression:  &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
	})
	if err != nil {
		return nil, fmt.Errorf("truth: open ClickHouse: %w", err)
	}
	return &ClickHouse{conn: conn, password: cfg.Password}, nil
}

// Close closes the connections.
func (c *ClickHouse) Close() error { return c.conn.Close() }

// Insert writes one block. All rows go to the partition of the run.
func (c *ClickHouse) Insert(ctx context.Context, runID string, rows []Row) error {
	return c.clean("insert", c.insert(ctx, runID, rows))
}

func (c *ClickHouse) insert(ctx context.Context, runID string, rows []Row) error {
	batch, err := c.conn.PrepareBatch(ctx, `INSERT INTO truth.auctions (run_id, sent_at, request_id, outcome,
		latency_us, bid_id, campaign_id, bid_price_micros, competitor_micros, floor_micros, competitor_mu,
		competitor_sigma, clear_price_micros, billed, clicked, converted, true_ctr, true_cvr)`)
	if err != nil {
		return err
	}
	defer func() { _ = batch.Close() }()
	for i := range rows {
		r := &rows[i]
		if err := batch.Append(runID, r.SentAt.UTC(), r.RequestID, r.Outcome, r.LatencyUs, r.BidID, r.CampaignID,
			r.BidPriceMicros, r.CompetitorMicros, r.FloorMicros, r.CompetitorMu, r.CompetitorSigma,
			r.ClearPriceMicros, r.Billed, r.Clicked, r.Converted, r.TrueCTR, r.TrueCVR); err != nil {
			return err
		}
	}
	return batch.Send()
}

// Count is the number of rows of the run.
func (c *ClickHouse) Count(ctx context.Context, runID string) (uint64, error) {
	var n uint64
	err := c.conn.QueryRow(ctx, "SELECT count() FROM truth.auctions WHERE run_id = ?", runID).Scan(&n)
	return n, c.clean("count", err)
}

// Present is how many rows of the run have one of the requests.
func (c *ClickHouse) Present(ctx context.Context, runID string, requestIDs []string) (uint64, error) {
	var n uint64
	err := c.conn.QueryRow(ctx, "SELECT count() FROM truth.auctions WHERE run_id = ? AND request_id IN (?)",
		runID, requestIDs).Scan(&n)
	return n, c.clean("look up", err)
}

// Totals sums up the rows of the run.
func (c *ClickHouse) Totals(ctx context.Context, runID string) (Totals, error) {
	var t Totals
	err := c.conn.QueryRow(ctx, totalsQuery, runID).Scan(&t.Rows, &t.Won, &t.Invalid, &t.Timeout, &t.SpendMicros)
	return t, c.clean("sum up", err)
}

// LastRun is the largest run_id that is a number.
func (c *ClickHouse) LastRun(ctx context.Context) (uint64, error) {
	var n uint64
	err := c.conn.QueryRow(ctx, "SELECT max(toUInt64OrZero(toString(run_id))) FROM truth.auctions").Scan(&n)
	return n, c.clean("find the last run in", err)
}

// The sum is taken in Int128: a plain sum of Int64 wraps around without a word.
// A total that does not fit Int64 is an error.
const totalsQuery = `SELECT count(), countIf(outcome = 'won'), countIf(outcome = 'invalid'),
	countIf(outcome = 'timeout'), accurateCast(sumIf(toInt128(clear_price_micros), outcome = 'won'), 'Int64')
	FROM truth.auctions WHERE run_id = ?`

// clean wraps an error without the password.
func (c *ClickHouse) clean(what string, err error) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	if c.password != "" {
		text = strings.ReplaceAll(text, c.password, "***")
	}
	return errors.New("truth: " + what + " truth.auctions: " + text)
}
