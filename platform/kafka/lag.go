package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
)

// lagTracker publishes the lag of the partitions of one Consumer or Reader. Both
// publish under the same names: a program must not read one topic in both ways
// with one registry.
type lagTracker struct {
	topic    string
	now      func() time.Time
	messages *prometheus.GaugeVec
	seconds  *prometheus.GaugeVec
	failures *prometheus.CounterVec

	mu    sync.Mutex
	parts map[int32]*partitionLag
	// The next assignment is the first of its member: what it does not have is
	// no longer ours.
	first bool
}

type partitionLag struct {
	assigned  time.Time
	caughtUp  time.Time // last time the lag was seen to be zero
	processed time.Time // timestamp of the last committed record
	messages  int64
	stale     bool // the last refresh did not learn the offsets

	// The oldest polled, not committed record.
	pending       time.Time
	pendingOffset int64
}

// offsets is what a refresh learned about a partition.
type offsets struct {
	lag      int64
	position int64 // where the group reads next
}

// lagOf takes -1 as "nothing committed": reading starts at the log start.
func lagOf(start, end, committed int64) offsets {
	position := max(start, committed)
	return offsets{lag: max(end-position, 0), position: position}
}

func newLagTracker(reg prometheus.Registerer, topic string, now func() time.Time) (*lagTracker, error) {
	labels := []string{"topic", "partition"}
	messages, err := register(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_consumer_lag_messages",
		Help: "End of the partition minus the position of the consumer: committed by the group, or of the reader.",
	}, labels))
	if err != nil {
		return nil, err
	}
	seconds, err := register(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_consumer_lag_seconds",
		Help: "0 without lag, otherwise the time since the consumer was last known to be up to date.",
	}, labels))
	if err != nil {
		return nil, err
	}
	failures, err := register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_consumer_lag_errors_total",
		Help: "Failed attempts to learn the lag; the lag gauges are stale then.",
	}, []string{"topic"}))
	if err != nil {
		return nil, err
	}
	return &lagTracker{
		topic: topic, now: now, messages: messages, seconds: seconds, failures: failures,
		parts: map[int32]*partitionLag{},
	}, nil
}

// register lets several consumers of one program share a collector.
func register[C prometheus.Collector](reg prometheus.Registerer, c C) (C, error) {
	err := reg.Register(c)
	if already, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
		if existing, ok := already.ExistingCollector.(C); ok {
			return existing, nil
		}
	}
	if err != nil {
		return c, fmt.Errorf("kafka: register metrics: %w", err)
	}
	return c, nil
}

func (l *lagTracker) newSession() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.first = true
}

// assign keeps the state of the partitions that were ours before.
func (l *lagTracker) assign(partitions []int32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.first {
		l.first = false
		for p := range l.parts {
			if !slices.Contains(partitions, p) {
				l.drop(p)
			}
		}
	}
	for _, p := range partitions {
		if l.parts[p] == nil {
			l.parts[p] = &partitionLag{assigned: l.now()}
		}
	}
}

func (l *lagTracker) forget(partitions []int32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, p := range partitions {
		l.drop(p)
	}
}

func (l *lagTracker) forgetAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for p := range l.parts {
		l.drop(p)
	}
}

func (l *lagTracker) drop(p int32) {
	delete(l.parts, p)
	l.messages.DeleteLabelValues(l.topic, strconv.Itoa(int(p)))
	l.seconds.DeleteLabelValues(l.topic, strconv.Itoa(int(p)))
}

func (l *lagTracker) partitions() []int32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]int32, 0, len(l.parts))
	for p := range l.parts {
		out = append(out, p)
	}
	return out
}

func (l *lagTracker) polled(batch []Message) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range batch {
		if s := l.parts[m.Partition]; s != nil && s.pending.IsZero() {
			s.pending, s.pendingOffset = m.Time, m.Offset
		}
	}
}

func (l *lagTracker) committed(batch []Message) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range batch {
		if s := l.parts[m.Partition]; s != nil {
			s.pending = time.Time{}
			s.processed = m.Time
		}
	}
}

// publish sets the gauges. asked are the partitions a refresh wanted to learn
// about and got what it learned; the ones missing in got keep their count and
// are stale.
func (l *lagTracker) publish(at time.Time, asked []int32, got map[int32]offsets) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	for p, s := range l.parts {
		if slices.Contains(asked, p) {
			o, ok := got[p]
			s.stale = !ok
			if ok {
				s.messages = o.lag
				if o.lag == 0 {
					s.caughtUp = at
				}
				// Committed although the confirmation never reached us.
				if o.position > s.pendingOffset {
					s.pending = time.Time{}
				}
			}
		}
		l.messages.WithLabelValues(l.topic, strconv.Itoa(int(p))).Set(float64(s.messages))
		l.seconds.WithLabelValues(l.topic, strconv.Itoa(int(p))).Set(s.age(now).Seconds())
	}
}

// age is 0 only when nothing waits and the offsets are fresh.
func (s *partitionLag) age(now time.Time) time.Duration {
	since := s.pending
	if since.IsZero() {
		if s.messages == 0 && !s.stale {
			return 0
		}
		since = s.caughtUp
		if s.processed.After(since) {
			since = s.processed
		}
	}
	if since.IsZero() {
		since = s.assigned
	}
	return max(now.Sub(since), 0)
}

// watchLag runs beside the processing, so a hung handler shows as a growing lag.
func (c *Consumer) watchLag(ctx context.Context, adm *kadm.Client, assigned <-chan struct{}) {
	ticker := time.NewTicker(c.lagInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-assigned:
		}
		c.refreshLag(ctx, adm)
	}
}

func (c *Consumer) refreshLag(ctx context.Context, adm *kadm.Client) {
	owned := c.lag.partitions()
	if len(owned) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, lagTimeout)
	defer cancel()
	at := c.cfg.Now()
	got, err := c.readLag(ctx, adm, owned)
	if errors.Is(ctx.Err(), context.Canceled) {
		return // Run is stopping; this is not a failure of Kafka
	}
	if err != nil {
		c.lag.failures.WithLabelValues(c.cfg.Topic).Inc()
	}
	c.lag.publish(at, owned, got)
	if c.onRefresh != nil {
		c.onRefresh()
	}
}

func (c *Consumer) readLag(ctx context.Context, adm *kadm.Client, owned []int32) (map[int32]offsets, error) {
	// The position first: the end read after it is never behind it.
	committed, err := adm.FetchOffsets(ctx, c.cfg.Group)
	if err != nil {
		return nil, fmt.Errorf("fetch committed offsets: %w", err)
	}
	starts, err := adm.ListStartOffsets(ctx, c.cfg.Topic)
	if err != nil {
		return nil, fmt.Errorf("list start offsets: %w", err)
	}
	ends, err := adm.ListEndOffsets(ctx, c.cfg.Topic)
	if err != nil {
		return nil, fmt.Errorf("list end offsets: %w", err)
	}
	out := map[int32]offsets{}
	var failed error
	for _, p := range owned {
		start, ok1 := starts.Lookup(c.cfg.Topic, p)
		end, ok2 := ends.Lookup(c.cfg.Topic, p)
		if !ok1 || !ok2 || start.Err != nil || end.Err != nil {
			failed = fmt.Errorf("partition %d: offsets not listed", p)
			continue
		}
		at := int64(-1)
		if o, ok := committed.Lookup(c.cfg.Topic, p); ok {
			if o.Err != nil {
				failed = o.Err
				continue
			}
			at = o.At
		}
		out[p] = lagOf(start.Offset, end.Offset, at)
	}
	return out, failed
}
