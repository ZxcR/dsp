package kafka

// Tests of the decisions that need no broker.

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TZ 3.3 written out once more: a change of the table must be a decision.
func TestTopicTable(t *testing.T) {
	day := 24 * time.Hour
	want := []Topic{
		{Name: "events", Writer: "tracker", Key: "bid_id, for the pixel user_id", Retention: 3 * day, Compression: "lz4", Acks: -1},
		{Name: "bids", Writer: "bidder", Key: "bid_id", Retention: day, Compression: "zstd", Acks: 1},
		{Name: "requests.sample", Writer: "bidder", Key: "none", Retention: day, Compression: "zstd", Acks: 1},
		{Name: "campaign.updates", Writer: "control", Key: "object kind and number", Compacted: true, Compression: "none", Acks: -1},
		{Name: "account.updates", Writer: "billing", Key: "advertiser_id", Compacted: true, Compression: "none", Acks: -1},
		{Name: "healthcheck", Writer: "kafkactl health", Key: "none", Retention: time.Hour, Compression: "none", Acks: -1},
	}
	if len(table) != len(want) {
		t.Fatalf("%d topics, want %d", len(table), len(want))
	}
	for i, got := range table {
		got.partitions = nil
		w := want[i]
		if got.Name != w.Name || got.Writer != w.Writer || got.Key != w.Key || got.Compacted != w.Compacted ||
			got.Retention != w.Retention || got.Compression != w.Compression || got.Acks != w.Acks {
			t.Errorf("got  %+v\nwant %+v", got, w)
		}
	}
}

func TestDifferences(t *testing.T) {
	w := wantedTopic{name: "x", partitions: 2, replicas: 3, configs: map[string]string{
		"cleanup.policy": "delete", "retention.ms": "1000", "retention.bytes": "-1",
		"min.insync.replicas": "2", "compression.type": "producer",
	}}
	same := func() map[string]string {
		return map[string]string{
			"cleanup.policy": "delete", "retention.ms": "1000", "retention.bytes": "-1",
			"min.insync.replicas": "2", "compression.type": "producer", "segment.ms": "5",
		}
	}
	if got := differences(w, []int{3, 3}, same()); len(got) != 0 {
		t.Errorf("equal topic: %v", got)
	}
	// Replicas are reported once, also when only a later partition differs.
	if got := differences(w, []int{3, 1}, same()); !slices.Equal(got, []Mismatch{{"x", "replicas", "3", "1"}}) {
		t.Errorf("replicas: %v", got)
	}
	if got := differences(w, []int{1, 1, 1}, same()); !slices.Equal(got, []Mismatch{
		{"x", "partitions", "2", "3"}, {"x", "replicas", "3", "1"},
	}) {
		t.Errorf("partitions: %v", got)
	}
	for key := range w.configs {
		settings := same()
		settings[key] = "other"
		got := differences(w, []int{3, 3}, settings)
		if !slices.Equal(got, []Mismatch{{"x", key, w.configs[key], "other"}}) {
			t.Errorf("%s: %v", key, got)
		}
	}
}

func TestCheckEcho(t *testing.T) {
	record := func(v string) *kgo.Record { return &kgo.Record{Value: []byte(v)} }
	if err := checkEcho([]*kgo.Record{record("a")}, "a"); err != nil {
		t.Error(err)
	}
	for name, records := range map[string][]*kgo.Record{
		"another message": {record("b")},
		"nothing":         nil,
		"two":             {record("a"), record("a")},
	} {
		if checkEcho(records, "a") == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestLagOf(t *testing.T) {
	for _, tt := range []struct {
		start, end, committed int64
		want                  offsets
	}{
		{0, 10, -1, offsets{10, 0}},
		{4, 10, -1, offsets{6, 4}}, // the beginning of the log is gone
		{0, 10, 7, offsets{3, 7}},
		{8, 10, 7, offsets{2, 8}},
		{0, 10, 10, offsets{0, 10}},
		{0, 10, 12, offsets{0, 12}},
	} {
		if got := lagOf(tt.start, tt.end, tt.committed); got != tt.want {
			t.Errorf("lagOf(%d, %d, %d) = %v, want %v", tt.start, tt.end, tt.committed, got, tt.want)
		}
	}
}

type testClock struct{ t atomic.Pointer[time.Time] }

func newTestClock(t time.Time) *testClock {
	c := &testClock{}
	c.set(t)
	return c
}

func (c *testClock) set(t time.Time) { c.t.Store(&t) }
func (c *testClock) now() time.Time  { return *c.t.Load() }

type lagFixture struct {
	*lagTracker
	t     *testing.T
	t0    time.Time
	clock *testClock
	reg   *prometheus.Registry
}

func newLagFixture(t *testing.T) *lagFixture {
	t.Helper()
	f := &lagFixture{t: t, t0: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC), reg: prometheus.NewRegistry()}
	f.clock = newTestClock(f.t0)
	l, err := newLagTracker(f.reg, "x", f.clock.now)
	if err != nil {
		t.Fatal(err)
	}
	f.lagTracker = l
	return f
}

func (f *lagFixture) after(seconds int) { f.clock.set(f.t0.Add(time.Duration(seconds) * time.Second)) }

// refresh publishes a refresh of partition 0: a nil got is a failed one.
func (f *lagFixture) refresh(got *offsets) {
	m := map[int32]offsets{}
	if got != nil {
		m[0] = *got
	}
	f.publish(f.clock.now(), []int32{0}, m)
}

func (f *lagFixture) check(step string, messages, seconds float64) {
	f.t.Helper()
	m := series(f.t, f.reg, "kafka_consumer_lag_messages")
	s := series(f.t, f.reg, "kafka_consumer_lag_seconds")
	if m["0"] != messages || s["0"] != seconds || len(m) != 1 || len(s) != 1 {
		f.t.Errorf("%s: messages %v seconds %v, want %v and %v", step, m, s, messages, seconds)
	}
}

func TestLagSeconds(t *testing.T) {
	f := newLagFixture(t)
	f.assign([]int32{0})
	f.after(10)
	f.refresh(&offsets{4, 0})
	f.check("never up to date: since assignment", 4, 10)
	f.refresh(&offsets{0, 4})
	f.check("caught up", 0, 0)
	f.after(25)
	f.refresh(&offsets{2, 4})
	f.check("since it was caught up", 2, 15)
	batch := []Message{{Offset: 4, Time: f.t0.Add(20 * time.Second)}}
	f.polled(batch)
	f.committed(batch)
	f.refresh(&offsets{1, 5})
	f.check("since the last processed record", 1, 5)
	f.after(60)
	f.refresh(nil)
	f.check("seconds grow without fresh offsets", 1, 40)
}

// A broker out of reach must not look like a consumer without lag.
func TestLagSecondsGrowWhileRefreshFails(t *testing.T) {
	f := newLagFixture(t)
	f.assign([]int32{0})
	f.refresh(&offsets{0, 3})
	f.after(30)
	f.refresh(nil)
	f.check("caught up, then no answer", 0, 30)
	f.after(90)
	f.refresh(nil)
	f.check("still no answer", 0, 90)
	f.refresh(&offsets{0, 3})
	f.check("an empty reachable topic", 0, 0)
}

func TestLagPendingRecord(t *testing.T) {
	f := newLagFixture(t)
	f.assign([]int32{0})
	f.refresh(&offsets{0, 3})
	f.after(100)
	f.polled([]Message{{Offset: 3, Time: f.t0.Add(40 * time.Second)}})
	// A newer record does not replace the oldest one.
	f.polled([]Message{{Offset: 4, Time: f.t0.Add(90 * time.Second)}})
	f.refresh(nil)
	f.check("pending with the lag last seen as zero", 0, 60)
	f.refresh(&offsets{2, 3})
	f.check("pending", 2, 60)
	// The commit reached the broker but its confirmation was lost.
	f.refresh(&offsets{0, 5})
	f.check("committed after all", 0, 0)
}

func TestLagStateOutlivesAFailedRun(t *testing.T) {
	f := newLagFixture(t)
	f.newSession()
	f.assign([]int32{0, 1})
	f.publish(f.clock.now(), []int32{0, 1}, map[int32]offsets{0: {0, 3}, 1: {0, 3}})
	f.after(50)
	f.newSession()
	f.assign([]int32{0}) // partition 1 went to another member
	f.refresh(&offsets{2, 3})
	f.check("state kept, the other partition gone", 2, 50)
	f.assign([]int32{1}) // a later, cooperative, assignment only adds
	if s := series(t, f.reg, "kafka_consumer_lag_messages"); len(s) != 1 {
		t.Errorf("before a refresh: %v", s)
	}
	f.refresh(&offsets{2, 3})
	if s := series(t, f.reg, "kafka_consumer_lag_messages"); len(s) != 2 {
		t.Errorf("after it: %v", s)
	}
	f.newSession()
	f.assign(nil)
	if s := series(t, f.reg, "kafka_consumer_lag_messages"); len(s) != 0 {
		t.Errorf("a member without partitions keeps %v", s)
	}
}

// franz-go reports lost partitions both when the group took them away and when
// the broker is out of reach; only the first removes the series.
func TestLostPartitions(t *testing.T) {
	for _, tt := range []struct {
		err  error
		left int
	}{
		{kerr.UnknownMemberID, 0},
		{kerr.IllegalGeneration, 0},
		{kerr.FencedInstanceID, 0},
		{errors.New("dial tcp: connection refused"), 1},
		{context.DeadlineExceeded, 1},
	} {
		reg := prometheus.NewRegistry()
		c, err := newConsumer(ConsumerConfig{
			Brokers: "127.0.0.1:1", Group: "g", Topic: Events, Registerer: reg, Now: time.Now,
			Handle: func(context.Context, []Message) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		s := newSession()
		cl, err := c.newClient(s)
		if err != nil {
			t.Fatal(err)
		}
		c.lag.assign([]int32{0})
		c.lag.publish(time.Now(), []int32{0}, map[int32]offsets{0: {1, 0}})
		lost := cl.OptValue(kgo.OnPartitionsLost).(func(context.Context, *kgo.Client, map[string][]int32))
		lost(context.Background(), cl, map[string][]int32{Events: {0}})
		for _, h := range cl.OptValue(kgo.WithHooks).([]kgo.Hook) {
			if h, ok := h.(kgo.HookGroupManageError); ok {
				h.OnGroupManageError(tt.err)
			}
		}
		if got := series(t, reg, "kafka_consumer_lag_messages"); len(got) != tt.left {
			t.Errorf("%v: series %v, want %d", tt.err, got, tt.left)
		}
		cl.Close()
	}
}

// An acks=1 record is not bound to a caller, so the producer must bound it.
func TestRecordLifetime(t *testing.T) {
	for topic, want := range map[string]time.Duration{Bids: 10 * time.Second, Events: 0} {
		p, err := NewProducer("127.0.0.1:1", topic)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.cl.OptValue(kgo.RecordDeliveryTimeout); got != want {
			t.Errorf("%s: record delivery timeout %v, want %v", topic, got, want)
		}
		p.cl.Close()
	}
}
