// Package publish takes the records of outbox to the topic campaign.updates
// (TZ 6.2). One instance does it at a time: the one that holds an advisory lock
// of the database. It also sends the heartbeats, removes old records and tells
// its owner when it leads, so that only the leader writes snapshots.
//
// The promise of a heartbeat: everything that has been in outbox for longer
// than snapshot.heartbeat_ms is confirmed by Kafka. A publisher that lags,
// stands or has lost the lock or the database sends none.
package publish

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/journal"
)

// lockKey is the advisory lock of the leader. It fits in 32 bits, so that
// pg_locks shows it in objid with classid 0.
const lockKey = 0x0D5C0203

const (
	// Limits of one round: records, and their payloads. Both keep far below what
	// a producer may buffer.
	batchRecords = 1000
	batchBytes   = 4 << 20
	cleanupRows  = 5000
	// cleanupTimeout is long: a removal holds up nothing.
	cleanupTimeout = time.Minute
	// keep is how long a published record stays.
	keep = "24 hours"
)

// Timing are the durations of the publisher.
type Timing struct {
	Poll    time.Duration // pause when there is nothing to send
	Retry   time.Duration // pause after a failure, and between attempts to lead
	Send    time.Duration // deadline of one write to Kafka
	Check   time.Duration // how often the lock is checked while a write runs
	Query   time.Duration // deadline of one query
	Fence   time.Duration // a new leader is silent for that long; must be above Send
	Cleanup time.Duration // how often old records are removed
}

// DefaultTiming is what the program runs with.
func DefaultTiming() Timing {
	return Timing{
		Poll: 100 * time.Millisecond, Retry: 500 * time.Millisecond,
		Send: 3 * time.Second, Check: 500 * time.Millisecond, Query: 5 * time.Second,
		// Above Send: see Publisher.send.
		Fence: 4 * time.Second, Cleanup: time.Minute,
	}
}

// Held tells whether this instance still holds the lock. Nil is yes; any
// failure to find out is an error.
type Held func(ctx context.Context) error

// Options of a Publisher.
type Options struct {
	// Connect are the settings of the connection that holds the lock.
	Connect   *pgx.ConnConfig
	Query     db.Querier // any other connection, for Held
	Brokers   string
	Heartbeat time.Duration // snapshot.heartbeat_ms
	Timing    Timing
	Now       func() time.Time // the technical clock
	Log       *slog.Logger
	Errors    *obs.Throttle
	Metrics   prometheus.Registerer
	// Lead runs while this instance leads; ctx ends with the leadership.
	// May be nil.
	Lead func(ctx context.Context, held Held)
	// BeforeSend is called between the check of the lock and the write,
	// AfterSend between a confirmed write of outbox and its mark. Nil outside
	// tests.
	BeforeSend, AfterSend func()
	// BeforeCheck is called before the lock is checked for a write, Dropped
	// once the producer of a write is thrown away. Nil outside tests.
	BeforeCheck, Dropped func()
}

// Publisher is one instance. Run is for one call.
type Publisher struct {
	Options

	leader    prometheus.Gauge
	published prometheus.Gauge
	delay     prometheus.Histogram
	// Technical time of the creation of the oldest record not yet confirmed, in
	// nanoseconds; 0 when there is none, or none is known.
	oldest atomic.Int64
}

// New checks the options and registers the metrics. It does not connect.
func New(o Options) (*Publisher, error) {
	t := o.Timing
	switch {
	case o.Connect == nil || o.Query == nil || o.Now == nil || o.Log == nil || o.Errors == nil || o.Metrics == nil:
		return nil, errors.New("publish: an option is not set")
	case o.Heartbeat <= 0:
		return nil, errors.New("publish: the period of heartbeats is not set")
	case t.Poll <= 0 || t.Retry <= 0 || t.Send <= 0 || t.Check <= 0 || t.Query <= 0 || t.Cleanup <= 0:
		return nil, errors.New("publish: a duration is not set")
	case t.Fence <= t.Send:
		return nil, errors.New("publish: the fence must be longer than the deadline of a write")
	}
	// Fails early on brokers that are not set.
	producer, err := kafka.NewProducer(o.Brokers, kafka.CampaignUpdates)
	if err != nil {
		return nil, err
	}
	drop(producer)
	p := &Publisher{
		Options: o,
		leader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "control_publisher_leader",
			Help: "1 on the instance that holds the lock of the publisher, otherwise 0.",
		}),
		published: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "control_outbox_published_id",
			Help: "Every record of outbox up to this number is confirmed by Kafka. Set by the leader only.",
		}),
		delay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "control_outbox_publish_delay_seconds",
			Help:    "Time from the saving of a change to the confirmation of Kafka.",
			Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300},
		}),
	}
	age := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "control_outbox_oldest_unpublished_seconds",
		Help: "Age of the oldest record of outbox that Kafka has not confirmed. Set by the leader only.",
	}, func() float64 {
		at := p.oldest.Load()
		if at == 0 {
			return 0
		}
		return p.Now().Sub(time.Unix(0, at)).Seconds()
	})
	for _, c := range []prometheus.Collector{p.leader, p.published, p.delay, age} {
		if err := o.Metrics.Register(c); err != nil {
			return nil, fmt.Errorf("publish: metrics: %w", err)
		}
	}
	return p, nil
}

// Run competes for the lock and publishes while it holds it, until ctx is done.
func (p *Publisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := p.session(ctx); err != nil && ctx.Err() == nil {
			p.Errors.Error("publisher: the lock or the database is lost", "cause", db.Cause(err))
		}
		pause(ctx, p.Timing.Retry)
	}
}

func pause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// session is the state of one leadership.
type session struct {
	conn     *pgx.Conn // holds the lock; used by one goroutine
	producer *kafka.Producer

	// Numbers of outbox: all up to watermark are confirmed. barrier is the last
	// number given out when the transaction xid started, 0 when not waiting.
	watermark, barrier int64
	xid                string

	heartbeatAt time.Time // of the next one
}

// session connects, waits for the lock and publishes. It ends when the
// connection fails: the lock goes with it.
func (p *Publisher) session(ctx context.Context) error {
	cfg := p.Connect.Copy()
	// The server notices a vanished instance and frees its lock.
	cfg.RuntimeParams["tcp_keepalives_idle"] = "5"
	cfg.RuntimeParams["tcp_keepalives_interval"] = "5"
	cfg.RuntimeParams["tcp_keepalives_count"] = "3"
	connectCtx, cancel := context.WithTimeout(ctx, p.Timing.Query)
	conn, err := pgx.ConnectConfig(connectCtx, cfg)
	cancel()
	if err != nil {
		return db.Step("connect for the lock", err)
	}
	s := &session{conn: conn}
	defer func() {
		// First what may still write, then the lock.
		drop(s.producer)
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = conn.Close(closeCtx) // the server frees the lock in any case
	}()

	for locked := false; ; {
		if err := p.query(ctx, func(ctx context.Context) error {
			return conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", int64(lockKey)).Scan(&locked)
		}); err != nil {
			return db.Step("take the lock", err)
		}
		if locked {
			break
		}
		pause(ctx, p.Timing.Retry)
		if ctx.Err() != nil {
			return nil
		}
	}
	p.leader.Set(1)
	p.Log.Info("publisher: this instance leads")
	defer func() {
		p.leader.Set(0)
		p.oldest.Store(0)
	}()

	// The previous leader may have lost its database while a write to Kafka was
	// in work. That write ends within Send: only after it may ours begin, or an
	// old version could follow a newer one.
	if err := p.fence(ctx, s); err != nil || ctx.Err() != nil {
		return err
	}

	lead, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		stop()
		wg.Wait()
	}()
	wg.Go(func() { p.cleanup(lead) })
	if p.Lead != nil {
		pid := int64(conn.PgConn().PID())
		wg.Go(func() { p.Lead(lead, p.held(pid)) })
	}

	for ctx.Err() == nil {
		more, err := p.round(ctx, s)
		var lost *lostError
		switch {
		case ctx.Err() != nil:
		case errors.As(err, &lost):
			return lost.err
		case err != nil:
			p.Errors.Error("publisher: cannot write to Kafka", "error", err.Error())
			pause(ctx, p.Timing.Retry)
		case !more:
			pause(ctx, p.Timing.Poll)
		}
	}
	return nil
}

func (p *Publisher) fence(ctx context.Context, s *session) error {
	end := time.NewTimer(p.Timing.Fence)
	defer end.Stop()
	tick := time.NewTicker(p.Timing.Check)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-end.C:
			return nil
		case <-tick.C:
			if err := p.ping(ctx, s.conn); err != nil {
				return db.Step("check the lock", err)
			}
		}
	}
}

// held asks pg_locks, through another connection, whether the backend pid still
// holds the lock.
func (p *Publisher) held(pid int64) Held {
	return func(ctx context.Context) error {
		var held bool
		err := p.query(ctx, func(ctx context.Context) error {
			return p.Query.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
    AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
    AND classid = 0 AND objid::bigint = $1 AND objsubid = 1 AND pid = $2 AND granted)`,
				int64(lockKey), pid).Scan(&held)
		})
		if err != nil {
			return db.Step("check the lock", err)
		}
		if !held {
			return errors.New("publish: the lock is lost")
		}
		return nil
	}
}

func (p *Publisher) query(ctx context.Context, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, p.Timing.Query)
	defer cancel()
	return f(ctx)
}

func (p *Publisher) ping(ctx context.Context, conn *pgx.Conn) error {
	return p.query(ctx, func(ctx context.Context) error {
		_, err := conn.Exec(ctx, "SELECT 1")
		return err
	})
}

// lostError ends the leadership. Any other error of a round is one of Kafka.
type lostError struct{ err error }

func (e *lostError) Error() string { return e.err.Error() }

func lost(step string, err error) error { return &lostError{db.Step(step, err)} }

// round publishes one batch and does what is due. more says that the next batch
// waits already.
func (p *Publisher) round(ctx context.Context, s *session) (more bool, err error) {
	// The heartbeat and the watermark go on while batches follow each other.
	more, sendErr := p.publish(ctx, s)
	var gone *lostError
	if errors.As(sendErr, &gone) {
		return false, sendErr
	}
	if err := p.advance(ctx, s); err != nil {
		return false, lost("find what is published", err)
	}
	if sendErr != nil {
		return false, sendErr
	}
	if !p.Now().Before(s.heartbeatAt) {
		if err := p.heartbeat(ctx, s); err != nil {
			return false, err
		}
	}
	return more, nil
}

// cleanup removes old published records until ctx, the leadership, ends. It
// works beside the publication, through another connection: a removal that is
// slow or fails holds back neither the records nor the lock.
func (p *Publisher) cleanup(ctx context.Context) {
	for ctx.Err() == nil {
		removal, cancel := context.WithTimeout(ctx, cleanupTimeout)
		tag, err := p.Query.Exec(removal, `DELETE FROM outbox WHERE id IN (SELECT id FROM outbox
    WHERE published_at < clock_timestamp() - $1::text::interval LIMIT $2)`, keep, cleanupRows)
		cancel()
		next := p.Timing.Cleanup
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			p.Errors.Error("publisher: cannot remove old records of outbox",
				"cause", db.Cause(db.Step("remove", err)))
		case tag.RowsAffected() == cleanupRows:
			next = p.Timing.Poll // there is more
		}
		pause(ctx, next)
	}
}

type record struct {
	ID      int64
	Key     []byte
	Payload []byte
	Age     float64 // seconds since the change was saved
}

// publish sends the oldest unpublished records, in the order of their numbers,
// and marks them once Kafka has confirmed them. It asks for what is not marked,
// not for what follows the last number: a smaller number may be committed later.
func (p *Publisher) publish(ctx context.Context, s *session) (bool, error) {
	var records []record
	if err := p.query(ctx, func(ctx context.Context) error {
		rows, err := s.conn.Query(ctx, `SELECT id, key, payload, age FROM (
    SELECT id, key, payload, age, sum(octet_length(payload)) OVER (ORDER BY id) - octet_length(payload) AS before
    FROM (SELECT id, key, payload, extract(epoch FROM clock_timestamp() - created_at)::float8 AS age
        FROM outbox WHERE published_at IS NULL AND topic = $1 ORDER BY id LIMIT $2) AS oldest) AS sized
WHERE before < $3 ORDER BY id`, kafka.CampaignUpdates, batchRecords, batchBytes)
		if err != nil {
			return err
		}
		records, err = pgx.CollectRows(rows, pgx.RowToStructByPos[record])
		return err
	}); err != nil {
		return false, lost("read outbox", err)
	}
	if len(records) == 0 {
		p.oldest.Store(0)
		return false, nil
	}
	ids := make([]int64, len(records))
	msgs := make([]kafka.Message, len(records))
	var age float64
	for i, r := range records {
		ids[i], msgs[i] = r.ID, kafka.Message{Key: r.Key, Value: r.Payload}
		age = max(age, r.Age)
	}
	p.oldest.Store(p.Now().Add(-time.Duration(age * float64(time.Second))).UnixNano())

	if err := p.send(ctx, s, func(ctx context.Context, producer *kafka.Producer) error {
		return producer.Produce(ctx, msgs...)
	}); err != nil {
		return false, err
	}
	if p.AfterSend != nil {
		p.AfterSend()
	}

	var delays []float64
	if err := p.query(ctx, func(ctx context.Context) error {
		rows, err := s.conn.Query(ctx, `UPDATE outbox SET published_at = clock_timestamp() WHERE id = ANY($1)
RETURNING extract(epoch FROM published_at - created_at)::float8`, ids)
		if err != nil {
			return err
		}
		delays, err = pgx.CollectRows(rows, pgx.RowTo[float64])
		return err
	}); err != nil {
		return false, lost("mark as published", err)
	}
	for _, d := range delays {
		p.delay.Observe(d)
	}
	// A full batch by number or by size: there is likely more, and the age of
	// what was sent is the best guess of the age of what waits.
	size := 0
	for _, r := range records {
		size += len(r.Payload)
	}
	more := len(records) == batchRecords || size >= batchBytes
	if !more {
		p.oldest.Store(0)
	}
	return more, nil
}

// send is the only way to Kafka. The deadline of the write starts before the
// lock is checked: whatever the check takes, the write ends within Send of a
// moment at which the lock was held, and the next leader is silent for longer
// than that. The lock is checked again while the write runs, and after any
// failure the producer is thrown away with what it still holds, at once: a
// write it retried later could follow newer versions.
func (p *Publisher) send(ctx context.Context, s *session, write func(context.Context, *kafka.Producer) error) error {
	leading := ctx
	ctx, cancel := context.WithTimeout(ctx, p.Timing.Send)
	defer cancel()
	if p.BeforeCheck != nil {
		p.BeforeCheck()
	}
	if err := p.ping(ctx, s.conn); err != nil {
		return lost("check the lock", err)
	}
	if p.BeforeSend != nil {
		p.BeforeSend()
	}
	// A process that was stopped here and woke up too late must not write: the
	// timer of the context may not have fired yet.
	if until, _ := ctx.Deadline(); !p.Now().Before(until) {
		drop(s.producer)
		s.producer = nil
		return errors.New("publish: too late to write after the check of the lock")
	}
	if s.producer == nil {
		producer, err := kafka.NewProducer(p.Brokers, kafka.CampaignUpdates)
		if err != nil {
			return err
		}
		s.producer = producer
	}

	done := make(chan error, 1)
	// The writer drops its producer itself: the check below may hang.
	go func(producer *kafka.Producer) {
		err := write(ctx, producer)
		if err != nil {
			p.discard(producer)
		}
		done <- err
	}(s.producer)
	tick := time.NewTicker(p.Timing.Check)
	defer tick.Stop()
	var gone error
	for {
		select {
		case err := <-done:
			switch {
			case err != nil:
				s.producer = nil
			case gone != nil:
				p.discard(s.producer)
				s.producer = nil
			}
			if gone != nil {
				return lost("check the lock", gone)
			}
			return err
		case <-tick.C:
			if gone == nil {
				if gone = p.ping(leading, s.conn); gone != nil {
					cancel()
				}
			}
		}
	}
}

// discard throws away the producer of a write that did not end well.
func (p *Publisher) discard(producer *kafka.Producer) {
	drop(producer)
	if p.Dropped != nil {
		p.Dropped()
	}
}

// drop closes a producer and discards what Kafka has not confirmed.
func drop(producer *kafka.Producer) {
	if producer == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // no waiting for a flush
	_ = producer.Close(ctx)
}

// advance moves the watermark. A number below the last one given out may belong
// to a transaction that is not committed yet. Every writer of outbox has its
// transaction number before it takes a number of outbox (package journal), so
// once all transactions older than one started after the reading of the last
// number are over, no record up to that number can still appear.
func (p *Publisher) advance(ctx context.Context, s *session) error {
	if s.barrier == 0 {
		var last int64
		if err := p.query(ctx, func(ctx context.Context) error {
			return s.conn.QueryRow(ctx, "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM outbox_id_seq").
				Scan(&last)
		}); err != nil {
			return err
		}
		if last <= s.watermark {
			p.published.Set(float64(s.watermark))
			return nil
		}
		if err := p.query(ctx, func(ctx context.Context) error {
			return s.conn.QueryRow(ctx, "SELECT pg_current_xact_id()::text").Scan(&s.xid)
		}); err != nil {
			return err
		}
		s.barrier = last
	}
	var over bool
	var unpublished *int64
	// One statement, so that both answers are of one snapshot.
	if err := p.query(ctx, func(ctx context.Context) error {
		return s.conn.QueryRow(ctx, `SELECT pg_snapshot_xmin(pg_current_snapshot()) >= $1::text::xid8,
    (SELECT min(id) FROM outbox WHERE published_at IS NULL AND topic = $2)`, s.xid, kafka.CampaignUpdates).
			Scan(&over, &unpublished)
	}); err != nil {
		return err
	}
	if !over {
		return nil
	}
	upTo := s.barrier
	if unpublished != nil {
		upTo = min(upTo, *unpublished-1)
	}
	s.watermark = max(s.watermark, upTo)
	if s.watermark >= s.barrier {
		s.barrier = 0
	}
	p.published.Set(float64(s.watermark))
	return nil
}

// heartbeat writes a Heartbeat into every partition, unless something has been
// waiting in outbox for longer than the period.
func (p *Publisher) heartbeat(ctx context.Context, s *session) error {
	at := p.Now()
	var fresh bool
	if err := p.query(ctx, func(ctx context.Context) error {
		return s.conn.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NULL AND topic = $1
    AND created_at < clock_timestamp() - $2::bigint * interval '1 millisecond')`,
			kafka.CampaignUpdates, p.Heartbeat.Milliseconds()).Scan(&fresh)
	}); err != nil {
		return lost("check outbox before a heartbeat", err)
	}
	if !fresh {
		return nil
	}
	value, err := proto.Marshal(&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Heartbeat{
		Heartbeat: &dspv1.Heartbeat{AtMs: at.UnixMilli()},
	}})
	if err != nil {
		return fmt.Errorf("publish: encode a heartbeat: %w", err)
	}
	msg := kafka.Message{Key: []byte(journal.HeartbeatKey), Value: value}
	if err := p.send(ctx, s, func(ctx context.Context, producer *kafka.Producer) error {
		partitions, err := producer.PartitionEnds(ctx)
		if err != nil {
			return err
		}
		for partition := range partitions {
			if err := producer.ProduceTo(ctx, partition, msg); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	s.heartbeatAt = at.Add(p.Heartbeat)
	return nil
}
