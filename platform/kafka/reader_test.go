package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/goleak"
)

// sink is a handler that keeps what it was given.
type sink struct {
	mu   sync.Mutex
	msgs []Message
}

func (s *sink) handle(_ context.Context, batch []Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, batch...)
	return nil
}

func (s *sink) all() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.msgs)
}

// values returns the numbers received from each partition, in the order of
// arrival, and checks that the offsets of a partition only grow.
func (s *sink) values(t *testing.T) map[int32][]int {
	t.Helper()
	out, last := map[int32][]int{}, map[int32]int64{}
	for _, m := range s.all() {
		if o, seen := last[m.Partition]; seen && m.Offset <= o {
			t.Errorf("partition %d: offset %d after %d", m.Partition, m.Offset, o)
		}
		last[m.Partition] = m.Offset
		n, err := strconv.Atoi(string(m.Value))
		if err != nil {
			t.Fatal(err)
		}
		out[m.Partition] = append(out[m.Partition], n)
	}
	return out
}

func (s *sink) numbers(t *testing.T) []int {
	t.Helper()
	var out []int
	for _, v := range s.values(t) {
		out = append(out, v...)
	}
	slices.Sort(out)
	return out
}

func span(from, to int) []int {
	var out []int
	for i := from; i < to; i++ {
		out = append(out, i)
	}
	return out
}

// await waits until ok holds.
func await(t *testing.T, what string, ok func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	limit := time.After(60 * time.Second)
	for !ok() {
		select {
		case <-tick.C:
		case <-limit:
			t.Fatal("timed out waiting for " + what)
		}
	}
}

// reading is a reader in its own goroutine.
type reading struct {
	*Reader
	reg    *prometheus.Registry
	cancel context.CancelFunc
	done   chan struct{}
	result error
}

func startReader(t *testing.T, brokers, topic string, offsets map[int32]int64, handle Handler, spoil ...func(*Reader)) *reading {
	t.Helper()
	return startReaderOn(t, prometheus.NewRegistry(), brokers, topic, offsets, handle, spoil...)
}

func startReaderOn(t *testing.T, reg *prometheus.Registry, brokers, topic string, offsets map[int32]int64,
	handle Handler, spoil ...func(*Reader)) *reading {
	t.Helper()
	r, err := newReader(ReaderConfig{Brokers: brokers, Topic: topic, Offsets: offsets, Handle: handle, Registerer: reg})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range spoil {
		f(r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	run := &reading{Reader: r, reg: reg, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(run.done)
		run.result = r.Run(ctx)
	}()
	t.Cleanup(func() { run.stop(t) })
	return run
}

func (r *reading) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.result
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

// stop cancels and checks that the reader stops at once.
func (r *reading) stop(t *testing.T) {
	t.Helper()
	started := time.Now()
	r.cancel()
	_ = r.wait(t)
	if took := time.Since(started); took > 2*time.Second {
		t.Errorf("Run took %v to stop", took)
	}
}

func (r *reading) isCaughtUp() bool {
	select {
	case <-r.CaughtUp():
		return true
	default:
		return false
	}
}

func (r *reading) awaitCaughtUp(t *testing.T) {
	t.Helper()
	select {
	case <-r.CaughtUp():
	case <-r.done:
		t.Fatalf("Run returned %v before it caught up", r.result)
	case <-time.After(60 * time.Second):
		t.Fatalf("not caught up, last error: %v", r.Err())
	}
}

// fill writes the numbers [from, to) into a partition.
func fill(t *testing.T, p *Producer, partition int32, from, to int) {
	t.Helper()
	if err := p.ProduceTo(deadline(t, 60*time.Second), partition, messages(from, to)...); err != nil {
		t.Fatal(err)
	}
}

func deleteBefore(t *testing.T, topic string, partition int32, offset int64) {
	t.Helper()
	offsets := kadm.Offsets{}
	offsets.AddOffset(topic, partition, offset, -1)
	resp, err := admin(t).DeleteRecords(deadline(t, 30*time.Second), offsets)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestReaderFromStartAndFromOffsets(t *testing.T) {
	spec := testTopic(t, 3)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 5)
	fill(t, p, 1, 5, 12) // partition 2 stays empty

	var whole sink
	r := startReader(t, broker(t), spec.Name, nil, whole.handle)
	r.awaitCaughtUp(t)
	// Everything that was there is handled by the time of CaughtUp.
	want := map[int32][]int{0: span(0, 5), 1: span(5, 12)}
	if got := whole.values(t); !maps.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("got %v", got)
	}
	if err := r.Err(); err != nil {
		t.Errorf("Err = %v", err)
	}
	if up := series(t, r.reg, "kafka_reader_up"); up[""] != 1 {
		t.Errorf("kafka_reader_up = %v", up)
	}
	// It goes on, the empty partition included.
	fill(t, p, 2, 12, 14)
	await(t, "new messages", func() bool { return len(whole.all()) == 14 })
	if got := whole.values(t)[2]; !slices.Equal(got, span(12, 14)) {
		t.Errorf("partition 2: %v", got)
	}

	// From offsets: partition 0 in the middle, 1 at its end, 2 not listed.
	var part sink
	second := startReader(t, broker(t), spec.Name, map[int32]int64{0: 3, 1: 7}, part.handle)
	second.awaitCaughtUp(t)
	want = map[int32][]int{0: span(3, 5), 2: span(12, 14)}
	if got := part.values(t); !maps.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("from offsets got %v", got)
	}
	for _, m := range part.all() {
		if m.Partition == 0 && string(m.Key) != "k"+string(m.Value) {
			t.Errorf("key %q of value %q", m.Key, m.Value)
		}
		if m.Partition == 0 && string(m.Value) != strconv.FormatInt(m.Offset, 10) {
			t.Errorf("value %q at offset %d", m.Value, m.Offset)
		}
		if time.Since(m.Time) > time.Minute {
			t.Errorf("time %v", m.Time)
		}
	}

	// Stopping removes the series of the gauge.
	second.stop(t)
	if !errors.Is(second.result, context.Canceled) {
		t.Errorf("Run returned %v", second.result)
	}
	if up := series(t, second.reg, "kafka_reader_up"); len(up) != 0 {
		t.Errorf("kafka_reader_up stays: %v", up)
	}
}

func TestReaderOfAnEmptyTopic(t *testing.T) {
	spec := testTopic(t, 3)
	var got sink
	r := startReader(t, broker(t), spec.Name, nil, got.handle)
	r.awaitCaughtUp(t)
	if len(got.all()) != 0 {
		t.Errorf("got %v", got.all())
	}
	fill(t, producerOf(t, spec), 1, 0, 1)
	await(t, "the first message", func() bool { return len(got.all()) == 1 })
}

func TestReaderIsNotCaughtUpWhileTheHandlerRuns(t *testing.T) {
	spec := testTopic(t, 1)
	fill(t, producerOf(t, spec), 0, 0, 3)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r := startReader(t, broker(t), spec.Name, nil, func(context.Context, []Message) error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	})
	<-entered
	if r.isCaughtUp() {
		t.Error("caught up before the handler returned")
	}
	close(release)
	r.awaitCaughtUp(t)
}

func TestReaderStopsOnAnErrorOfTheHandler(t *testing.T) {
	spec := testTopic(t, 1)
	fill(t, producerOf(t, spec), 0, 0, 3)
	bad := errors.New("cannot parse")
	r := startReader(t, broker(t), spec.Name, nil, func(context.Context, []Message) error { return bad })
	if err := r.wait(t); !errors.Is(err, bad) {
		t.Fatalf("Run returned %v", err)
	}
	if r.isCaughtUp() {
		t.Error("caught up on a failed batch")
	}
	if !errors.Is(r.Err(), bad) {
		t.Errorf("Err = %v", r.Err())
	}
	if err := r.Run(deadline(t, time.Second)); err == nil || !strings.Contains(err.Error(), "once") {
		t.Errorf("the second Run returned %v", err)
	}
}

// A transaction leaves a control record after its messages: the end of the
// partition is one past the last message.
func TestReaderCatchesUpPastControlRecords(t *testing.T) {
	spec := testTopic(t, 1)
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker(t)), kgo.TransactionalID(spec.Name),
		kgo.DefaultProduceTopic(spec.Name))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := deadline(t, 60*time.Second)
	for _, commit := range []kgo.TransactionEndTry{kgo.TryCommit, kgo.TryCommit} {
		if err := cl.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := cl.ProduceSync(ctx, kgo.StringRecord("7")).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := cl.EndTransaction(ctx, commit); err != nil {
			t.Fatal(err)
		}
	}
	ends, err := endOffsets(ctx, admin(t), spec.Name)
	if err != nil || ends[0] != 4 {
		t.Fatalf("ends %v, %v: want two messages and two markers", ends, err)
	}

	var got sink
	r := startReader(t, broker(t), spec.Name, nil, got.handle)
	r.awaitCaughtUp(t)
	if n := got.numbers(t); !slices.Equal(n, []int{7, 7}) {
		t.Errorf("got %v", n)
	}
	// Starting right before the last marker: no message at all.
	var none sink
	startReader(t, broker(t), spec.Name, map[int32]int64{0: 3}, none.handle).awaitCaughtUp(t)
	if len(none.all()) != 0 {
		t.Errorf("got %v", none.all())
	}
}

// compactedTopic is compacted as soon and as often as the broker can.
func compactedTopic(t *testing.T) Topic {
	t.Helper()
	spec := Topic{Name: "test-compact-" + strconv.FormatInt(time.Now().UnixNano(), 36), Compression: NoCompression, Acks: AcksAll}
	ctx := deadline(t, 30*time.Second)
	adm := admin(t)
	err := create(ctx, adm, wantedTopic{name: spec.Name, partitions: 1, replicas: 1, configs: map[string]string{
		"cleanup.policy": "compact", "segment.ms": "100", "min.cleanable.dirty.ratio": "0.01",
		"max.compaction.lag.ms": "100",
	}})
	if err == nil {
		err = waitVisible(ctx, adm, []string{spec.Name})
	}
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestReaderReadsThroughTheHolesOfCompaction(t *testing.T) {
	spec := compactedTopic(t)
	p := producerOf(t, spec)
	write := func(key string, n int) {
		t.Helper()
		produce(t, p, []Message{{Key: []byte(key), Value: []byte(strconv.Itoa(n))}})
	}
	write("kept", 0)
	for i := 1; i <= 5; i++ {
		write("overwritten", i)
	}
	// The log rolls only when something is written after segment.ms, and the
	// cleaner looks every 15 seconds.
	next, tick := 6, time.NewTicker(time.Second)
	defer tick.Stop()
	var got sink
	for {
		<-tick.C
		write("other", next)
		next++
		if next > 90 {
			t.Fatal("the topic was not compacted")
		}
		got = sink{}
		r := startReader(t, broker(t), spec.Name, nil, got.handle)
		r.awaitCaughtUp(t)
		r.stop(t)
		if n := got.numbers(t); !slices.Contains(n, 2) {
			break
		}
	}
	// A hole between "kept" at 0 and the last value of "overwritten" at 5.
	n := got.numbers(t)
	if !slices.Contains(n, 0) || !slices.Contains(n, 5) || n[len(n)-1] != next-1 {
		t.Fatalf("got %v, last written %d", n, next-1)
	}

	// The holes are not lag.
	ends, err := endOffsets(deadline(t, 30*time.Second), admin(t), spec.Name)
	if err != nil {
		t.Fatal(err)
	}
	// An offset inside the hole.
	var tail sink
	held := startReader(t, broker(t), spec.Name, map[int32]int64{0: 2}, tail.handle, holdAt(ends[0]))
	held.awaitCaughtUp(t)
	if !noLag(t, held, "0") {
		m, s := lagNow(t, held)
		t.Errorf("messages %v, seconds %v", m, s)
	}
	if first := tail.all()[0]; first.Offset != 5 {
		t.Errorf("first message at offset %d, want 5", first.Offset)
	}
}

func TestReaderOffsetBeforeTheStartOfTheLog(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 10)
	deleteBefore(t, spec.Name, 0, 6)
	var got sink
	r := startReader(t, broker(t), spec.Name, map[int32]int64{0: 2}, got.handle)
	r.awaitCaughtUp(t)
	if n := got.numbers(t); !slices.Equal(n, span(6, 10)) {
		t.Errorf("got %v", n)
	}

	// Nothing left: the log starts where it ends.
	deleteBefore(t, spec.Name, 0, 10)
	var none sink
	emptied := startReader(t, broker(t), spec.Name, map[int32]int64{0: 2}, none.handle, often)
	emptied.awaitCaughtUp(t)
	await(t, "no lag of an emptied log", func() bool { return noLag(t, emptied, "0") })
	if len(none.all()) != 0 {
		t.Errorf("got %v", none.all())
	}
}

// The start of the log passes the position while the reader runs.
func TestReaderOvertakenByTheStartOfTheLog(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 2)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var got sink
	r := startReader(t, broker(t), spec.Name, nil, func(ctx context.Context, b []Message) error {
		once.Do(func() {
			close(entered)
			<-release
		})
		return got.handle(ctx, b)
	})
	<-entered
	fill(t, p, 0, 2, 10)
	deleteBefore(t, spec.Name, 0, 6)
	close(release)
	await(t, "messages after the gap", func() bool { return len(got.all()) == 6 })
	if n := got.numbers(t); !slices.Equal(n, []int{0, 1, 6, 7, 8, 9}) {
		t.Errorf("got %v", n)
	}
	select {
	case <-r.done:
		t.Errorf("Run returned %v", r.result)
	default:
	}
}

func TestReaderOffsetsOfAnotherLog(t *testing.T) {
	spec := testTopic(t, 2)
	fill(t, producerOf(t, spec), 0, 0, 3)
	for name, offsets := range map[string]map[int32]int64{
		"past the end":           {0: 4},
		"past an empty one":      {0: 3, 1: 1}, // nothing to read in partition 0
		"a partition that is no": {0: 1, 2: 0},
	} {
		var got sink
		r := startReader(t, broker(t), spec.Name, offsets, got.handle)
		if err := r.wait(t); !errors.Is(err, ErrLogReset) || !errors.Is(r.Err(), ErrLogReset) {
			t.Errorf("%s: Run returned %v, Err %v", name, err, r.Err())
		}
		if len(got.all()) != 0 || r.isCaughtUp() {
			t.Errorf("%s: read something", name)
		}
		if up := series(t, r.reg, "kafka_reader_up"); up[""] != 0 || len(up) != 1 {
			t.Errorf("%s: kafka_reader_up = %v", name, up)
		}
	}
}

// recreate deletes a topic of one partition and creates it again.
func recreate(t *testing.T, name string) {
	t.Helper()
	ctx := deadline(t, 30*time.Second)
	adm := admin(t)
	resp, err := adm.DeleteTopics(ctx, name)
	if err == nil {
		err = resp[name].Err
	}
	if err != nil {
		t.Fatal(err)
	}
	// Longer than the old log, so that the offsets alone do not show it.
	await(t, "the new topic", func() bool {
		return create(ctx, adm, wantedTopic{name: name, partitions: 1, replicas: 1}) == nil
	})
	if err := waitVisible(ctx, adm, []string{name}); err != nil {
		t.Fatal(err)
	}
}

func TestReaderTopicRecreatedWhileReading(t *testing.T) {
	spec := testTopic(t, 1)
	fill(t, producerOf(t, spec), 0, 0, 3)
	var got sink
	r := startReader(t, broker(t), spec.Name, nil, got.handle)
	r.awaitCaughtUp(t)

	recreate(t, spec.Name)
	fill(t, producerOf(t, spec), 0, 100, 110)
	if err := r.wait(t); !errors.Is(err, ErrLogReset) {
		t.Fatalf("Run returned %v", err)
	}
	if n := got.numbers(t); !slices.Equal(n, span(0, 3)) {
		t.Errorf("got %v", n)
	}
}

func TestReaderSurvivesARestartOfTheBroker(t *testing.T) {
	spec := testTopic(t, 2)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 5)
	var got sink
	r := startReader(t, broker(t), spec.Name, nil, got.handle)
	r.awaitCaughtUp(t)

	restarted := make(chan struct{})
	go func() {
		defer close(restarted)
		docker(t, "restart", containerName)
	}()
	await(t, "the outage to show", func() bool { return r.Err() != nil })
	if up := series(t, r.reg, "kafka_reader_up"); up[""] != 0 || len(up) != 1 {
		t.Errorf("kafka_reader_up = %v", up)
	}
	<-restarted
	// Written while the reader may still be in its pause.
	fill(t, p, 0, 5, 10)
	fill(t, p, 1, 10, 15)
	await(t, "the messages after the restart", func() bool { return len(got.all()) >= 15 })
	want := map[int32][]int{0: span(0, 10), 1: span(10, 15)}
	if v := got.values(t); !maps.EqualFunc(v, want, slices.Equal) {
		t.Errorf("got %v", v)
	}
	await(t, "recovery", func() bool { return r.Err() == nil })
	if up := series(t, r.reg, "kafka_reader_up"); up[""] != 1 {
		t.Errorf("kafka_reader_up = %v", up)
	}
	if n := series(t, r.reg, "kafka_reader_errors_total"); n[""] == 0 {
		t.Error("no failures counted")
	}
}

// A broker that accepts connections and answers nothing, while one reader is
// reading and when another one starts.
func TestReaderWhileKafkaHangs(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 3)
	ignore := goleak.IgnoreCurrent()
	var got, other, running sink
	before := startReader(t, broker(t), spec.Name, nil, running.handle)
	before.awaitCaughtUp(t)
	var late, canceled *reading
	parent := t // the readers outlive the pause
	t.Run("paused", func(t *testing.T) {
		pause(t)
		paused := time.Now()
		late = startReader(parent, brokerAddr, spec.Name, nil, got.handle)
		canceled = startReader(parent, brokerAddr, spec.Name, nil, other.handle)
		for name, r := range map[string]*reading{"reading": before, "starting": late} {
			await(t, "a failed attempt of the reader "+name, func() bool {
				return series(t, r.reg, "kafka_reader_errors_total")[""] > 0
			})
			// Its own deadline of a request, not the longer one of the library.
			if took := time.Since(paused); took > requestTimeout+3*time.Second {
				t.Errorf("%s: the hang showed after %v", name, took)
			}
			if r.Err() == nil {
				t.Errorf("%s: Err is nil", name)
			}
		}
		if late.isCaughtUp() {
			t.Error("caught up with a hung broker")
		}
		canceled.stop(t) // in the middle of a request
		if !errors.Is(canceled.result, context.Canceled) {
			t.Errorf("Run returned %v", canceled.result)
		}
	})
	// Unpaused: the same readers go on from their places.
	late.awaitCaughtUp(t)
	fill(t, p, 0, 3, 5)
	for name, s := range map[string]*sink{"reading": &running, "starting": &got} {
		await(t, "new messages of the reader "+name, func() bool { return len(s.all()) >= 5 })
		if n := s.numbers(t); !slices.Equal(n, span(0, 5)) {
			t.Errorf("%s: got %v", name, n)
		}
	}
	before.stop(t)
	late.stop(t)
	goleak.VerifyNone(t, ignore)
}

func TestReaderCanceled(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	spec := testTopic(t, 1)
	for name, address := range map[string]string{"waiting for messages": broker(t), "closed port": closed} {
		t.Run(name, func(t *testing.T) {
			ignore := goleak.IgnoreCurrent()
			var got sink
			r := startReader(t, address, spec.Name, nil, got.handle)
			if address == closed {
				await(t, "a failed attempt", func() bool {
					return series(t, r.reg, "kafka_reader_errors_total")[""] > 0
				})
			} else {
				r.awaitCaughtUp(t)
			}
			r.stop(t)
			if !errors.Is(r.result, context.Canceled) {
				t.Errorf("Run returned %v", r.result)
			}
			goleak.VerifyNone(t, ignore)
		})
	}
}

func TestReaderOfAMissingTopicRetries(t *testing.T) {
	var got sink
	r := startReader(t, broker(t), "test-never-created", nil, got.handle)
	await(t, "a second attempt", func() bool { return series(t, r.reg, "kafka_reader_errors_total")[""] > 1 })
	if r.Err() == nil || r.isCaughtUp() {
		t.Errorf("Err %v, caught up %v", r.Err(), r.isCaughtUp())
	}
	select {
	case <-r.done:
		t.Errorf("Run returned %v", r.result)
	default:
	}
}

func TestReaderConfig(t *testing.T) {
	good := func() ReaderConfig {
		return ReaderConfig{
			Brokers: "127.0.0.1:1", Topic: CampaignUpdates, Registerer: prometheus.NewRegistry(),
			Handle: func(context.Context, []Message) error { return nil },
		}
	}
	for _, topic := range []string{CampaignUpdates, AccountUpdates} {
		cfg := good()
		cfg.Topic = topic
		if _, err := NewReader(cfg); err != nil {
			t.Errorf("%s: %v", topic, err)
		}
	}
	for name, spoil := range map[string]func(*ReaderConfig){
		"kept by time":       func(c *ReaderConfig) { c.Topic = Events },
		"health check":       func(c *ReaderConfig) { c.Topic = Healthcheck },
		"unknown":            func(c *ReaderConfig) { c.Topic = "nope" },
		"no brokers":         func(c *ReaderConfig) { c.Brokers = "" },
		"no handler":         func(c *ReaderConfig) { c.Handle = nil },
		"no registerer":      func(c *ReaderConfig) { c.Registerer = nil },
		"negative offset":    func(c *ReaderConfig) { c.Offsets = map[int32]int64{0: -1} },
		"negative partition": func(c *ReaderConfig) { c.Offsets = map[int32]int64{-1: 0} },
	} {
		cfg := good()
		spoil(&cfg)
		if _, err := NewReader(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Readers of one program share the metrics.
	cfg := good()
	for range 2 {
		if _, err := NewReader(cfg); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProduceTo(t *testing.T) {
	for _, acks := range []Acks{AcksAll, AcksLeader} {
		t.Run(fmt.Sprint("acks ", acks), func(t *testing.T) {
			spec := testTopic(t, 3)
			spec.Acks = acks
			p := producerOf(t, spec)
			ctx := deadline(t, 30*time.Second)
			// The same key everywhere: only the argument chooses the partition.
			for partition := range int32(3) {
				for range partition + 1 {
					if err := p.ProduceTo(ctx, partition, Message{Key: []byte("hb"), Value: []byte("1")}); err != nil {
						t.Fatal(err)
					}
				}
			}
			ends, err := p.PartitionEnds(ctx)
			if err != nil || !maps.Equal(ends, map[int32]int64{0: 1, 1: 2, 2: 3}) {
				t.Fatalf("ends %v, %v", ends, err)
			}
			for _, partition := range []int32{3, -1} {
				err := p.ProduceTo(deadline(t, 10*time.Second), partition, secretMessage())
				if err == nil || errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), secretValue) {
					t.Errorf("partition %d: %v", partition, err)
				}
			}
			// Produce still goes by the key, to one partition.
			for range 4 {
				produce(t, p, []Message{{Key: []byte("hb"), Value: []byte("2")}})
			}
			after, err := p.PartitionEnds(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var grown []int64
			for partition, end := range after {
				if end != ends[partition] {
					grown = append(grown, end-ends[partition])
				}
			}
			if !slices.Equal(grown, []int64{4}) {
				t.Errorf("ends %v, then %v", ends, after)
			}
			if err := p.ProduceTo(context.Background(), 0, secretMessage()); err == nil {
				t.Error("accepted a context without a deadline")
			}
			if err := p.ProduceTo(ctx, 0, messages(0, 1)...); err != nil {
				t.Fatal(err)
			}
			if err := p.Close(ctx); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestPartitionEndsAreAllOrAnError(t *testing.T) {
	missing := producerOf(t, Topic{Name: "test-never-created", Acks: AcksAll})
	if ends, err := missing.PartitionEnds(deadline(t, 3*time.Second)); err == nil {
		t.Errorf("a missing topic: %v", ends)
	}
	closed, err := NewProducer("127.0.0.1:1", CampaignUpdates)
	if err != nil {
		t.Fatal(err)
	}
	defer closed.close()
	if ends, err := closed.PartitionEnds(deadline(t, time.Second)); err == nil {
		t.Errorf("no broker: %v", ends)
	}
}

// What was not confirmed in either client is counted by Close.
func TestCloseCountsWhatProduceToLeft(t *testing.T) {
	p, err := NewProducer("127.0.0.1:1", CampaignUpdates)
	if err != nil {
		t.Fatal(err)
	}
	p.direct.Produce(context.Background(), &kgo.Record{Value: []byte("x")}, func(*kgo.Record, error) {})
	if err := p.Close(deadline(t, time.Second)); err == nil || !strings.Contains(err.Error(), "1 records not confirmed") {
		t.Errorf("Close returned %v", err)
	}
}

// sickness is what is wrong with partition 1 of a reader.
type sickness int32

const (
	healthy    sickness = iota
	leaderless          // the metadata names no leader, its fetches are refused
	hung                // its requests get no answer until their deadline
)

// infect stands between the reader and Kafka: one broker cannot lose or hang the
// leader of one partition only. The requests made for partition 1 are answered
// as ill says; the rest reach the broker. A request that starts to hang is told
// to stuck.
func infect(r *Reader, ill *atomic.Int32, stuck chan<- struct{}) {
	r.send = func(ctx context.Context, cl *kgo.Client, partition, broker int32, req kmsg.Request) (kmsg.Response, error) {
		state := sickness(ill.Load())
		if state == hung && partition == 1 {
			select {
			case stuck <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if _, fetch := req.(*kmsg.FetchRequest); fetch && state == leaderless && partition == 1 {
			return nil, kerr.NotLeaderForPartition
		}
		resp, err := sendRequest(ctx, cl, partition, broker, req)
		if m, ok := resp.(*kmsg.MetadataResponse); ok && err == nil && state == leaderless {
			for i := range m.Topics {
				for j := range m.Topics[i].Partitions {
					if p := &m.Topics[i].Partitions[j]; p.Partition == 1 {
						p.Leader, p.ErrorCode = -1, kerr.LeaderNotAvailable.Code
					}
				}
			}
		}
		return resp, err
	}
}

func TestReaderSickPartitionDoesNotDelayTheOthers(t *testing.T) {
	for name, tt := range map[string]struct {
		state     sickness
		fromStart bool
	}{
		"no leader from the start": {leaderless, true},
		"no leader while reading":  {leaderless, false},
		"hung from the start":      {hung, true},
		"hung while reading":       {hung, false},
	} {
		t.Run(name, func(t *testing.T) {
			spec := testTopic(t, 2)
			p := producerOf(t, spec)
			fill(t, p, 0, 0, 2)
			fill(t, p, 1, 100, 102)
			var got sink
			var ill atomic.Int32
			stuck := make(chan struct{}, 1)
			if tt.fromStart {
				ill.Store(int32(tt.state))
			}
			ignore := goleak.IgnoreCurrent()
			r := startReader(t, broker(t), spec.Name, nil, got.handle, func(r *Reader) { infect(r, &ill, stuck) })
			if !tt.fromStart {
				r.awaitCaughtUp(t)
				ill.Store(int32(tt.state))
			}
			await(t, "the failure to show", func() bool {
				return r.Err() != nil && series(t, r.reg, "kafka_reader_errors_total")[""] > 0
			})

			for i := range 3 {
				if tt.state == hung { // written while a request is hanging
					select {
					case <-stuck: // of a request that may be over by now
					default:
					}
					select {
					case <-stuck:
					case <-time.After(60 * time.Second):
						t.Fatal("no request of partition 1 is hanging")
					}
				}
				before := len(got.values(t)[0])
				written := time.Now()
				fill(t, p, 0, 2+i, 3+i)
				await(t, "a message of the healthy partition", func() bool { return len(got.values(t)[0]) > before })
				if took := time.Since(written); took > 2*time.Second {
					t.Errorf("the healthy partition took %v", took)
				}
			}
			if r.Err() == nil || series(t, r.reg, "kafka_reader_up")[""] != 0 {
				t.Errorf("Err %v while a partition is down", r.Err())
			}
			if tt.fromStart && r.isCaughtUp() {
				t.Error("caught up without partition 1")
			}

			fill(t, p, 1, 102, 105)
			ill.Store(int32(healthy))
			r.awaitCaughtUp(t)
			await(t, "what partition 1 held", func() bool { return len(got.values(t)[1]) >= 5 })
			want := map[int32][]int{0: span(0, 5), 1: span(100, 105)}
			if v := got.values(t); !maps.EqualFunc(v, want, slices.Equal) {
				t.Errorf("got %v", v)
			}
			await(t, "recovery", func() bool { return r.Err() == nil })
			if up := series(t, r.reg, "kafka_reader_up"); up[""] != 1 {
				t.Errorf("kafka_reader_up = %v", up)
			}
			r.stop(t)
			goleak.VerifyNone(t, ignore)
		})
	}
}

// Long polls of idle partitions must not queue one behind another. The polls
// are made long here: a partition with a connection of its own is answered as
// soon as it has data, one that queues waits for whole polls of others.
func TestReaderIdlePartitionsDoNotDelayEachOther(t *testing.T) {
	spec := testTopic(t, 6)
	p := producerOf(t, spec)
	var got sink
	var long atomic.Bool
	r := startReader(t, broker(t), spec.Name, nil, got.handle, func(r *Reader) {
		r.send = func(ctx context.Context, cl *kgo.Client, partition, broker int32, req kmsg.Request) (kmsg.Response, error) {
			if fetch, ok := req.(*kmsg.FetchRequest); ok && long.Load() {
				fetch.MaxWaitMillis = 3000
			}
			return sendRequest(ctx, cl, partition, broker, req)
		}
	})
	r.awaitCaughtUp(t)
	long.Store(true)
	<-time.After(2 * fetchWait) // every partition is in a long poll by now
	for i := range 6 {
		written := time.Now()
		fill(t, p, int32(5-i), i, i+1)
		await(t, "the message", func() bool { return len(got.all()) == i+1 })
		if took := time.Since(written); took > 2*time.Second {
			t.Errorf("message %d took %v", i, took)
		}
	}
}

func TestReaderHandlesOneBatchAtATime(t *testing.T) {
	spec := testTopic(t, 3)
	p := producerOf(t, spec)
	for partition := range int32(3) {
		fill(t, p, partition, 0, 1)
	}
	entered, release := make(chan struct{}, 10), make(chan struct{})
	startReader(t, broker(t), spec.Name, nil, func(context.Context, []Message) error {
		entered <- struct{}{}
		<-release
		return nil
	})
	// Runs before the reader is stopped, so that a failed test does not hang.
	t.Cleanup(sync.OnceFunc(func() { close(release) }))
	<-entered
	select {
	case <-entered:
		t.Fatal("the handler runs twice at once")
	case <-time.After(time.Second):
	}
}

func TestReaderHandlesNothingAfterAFailedBatch(t *testing.T) {
	spec := testTopic(t, 3)
	p := producerOf(t, spec)
	for partition := range int32(3) {
		fill(t, p, partition, 0, 1)
	}
	bad := errors.New("cannot parse")
	var calls atomic.Int32
	r := startReader(t, broker(t), spec.Name, nil, func(context.Context, []Message) error {
		calls.Add(1)
		<-time.After(time.Second) // the other partitions get their messages meanwhile
		return bad
	})
	if err := r.wait(t); !errors.Is(err, bad) || !errors.Is(r.Err(), bad) {
		t.Fatalf("Run returned %v, Err %v", err, r.Err())
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("%d calls of the handler", n)
	}
}

// The answer that shows a reset of the log can come together with the deadline
// of its request. It ends Run all the same. The answers here are those of the
// broker, held until the deadline and changed where the broker cannot.
func TestReaderResetAnsweredAtTheDeadline(t *testing.T) {
	// late holds the answer until the deadline of its request.
	late := func(ctx context.Context, resp kmsg.Response, err error) (kmsg.Response, error) {
		<-ctx.Done()
		return resp, err
	}
	endListing := func(req kmsg.Request) bool {
		list, ok := req.(*kmsg.ListOffsetsRequest)
		return ok && list.Topics[0].Partitions[0].Timestamp == logEnd
	}
	for name, tt := range map[string]struct {
		offsets map[int32]int64
		// spoil answers the requests of the partition after they reached the broker.
		spoil func(ctx context.Context, req kmsg.Request, resp kmsg.Response, err error) (kmsg.Response, error)
	}{
		"the topic was recreated": {nil, func(ctx context.Context, _ kmsg.Request, resp kmsg.Response, err error) (kmsg.Response, error) {
			if m, ok := resp.(*kmsg.MetadataResponse); ok && err == nil {
				m.Topics[0].TopicID[0]++
				return late(ctx, resp, err)
			}
			return resp, err
		}},
		"an offset past the end": {map[int32]int64{0: 5}, func(ctx context.Context, req kmsg.Request, resp kmsg.Response, err error) (kmsg.Response, error) {
			if endListing(req) {
				return late(ctx, resp, err)
			}
			return resp, err
		}},
		// The fetch is refused, and the log turns out to end before the position.
		"the end was lost": {map[int32]int64{0: 3}, func() func(context.Context, kmsg.Request, kmsg.Response, error) (kmsg.Response, error) {
			refused := false // one goroutine reads the only partition
			return func(ctx context.Context, req kmsg.Request, resp kmsg.Response, err error) (kmsg.Response, error) {
				if f, ok := resp.(*kmsg.FetchResponse); ok && err == nil {
					f.Topics[0].Partitions[0].ErrorCode = kerr.OffsetOutOfRange.Code
					refused = true
				}
				if refused && endListing(req) {
					resp.(*kmsg.ListOffsetsResponse).Topics[0].Partitions[0].Offset = 1
					return late(ctx, resp, err)
				}
				return resp, err
			}
		}()},
	} {
		t.Run(name, func(t *testing.T) {
			spec := testTopic(t, 1)
			fill(t, producerOf(t, spec), 0, 0, 3)
			var got sink
			r := startReader(t, broker(t), spec.Name, tt.offsets, got.handle, func(r *Reader) {
				r.send = func(ctx context.Context, cl *kgo.Client, partition, broker int32, req kmsg.Request) (kmsg.Response, error) {
					resp, err := sendRequest(ctx, cl, partition, broker, req)
					if partition < 0 {
						return resp, err
					}
					return tt.spoil(ctx, req, resp, err)
				}
			})
			if err := r.wait(t); !errors.Is(err, ErrLogReset) || !errors.Is(r.Err(), ErrLogReset) {
				t.Errorf("Run returned %v, Err %v", err, r.Err())
			}
		})
	}
}

// What a refused offset means. A log that lost its end without being recreated
// cannot be made with a healthy broker, so the decision is asked directly.
func TestReaderRefusedOffset(t *testing.T) {
	spec := testTopic(t, 1)
	fill(t, producerOf(t, spec), 0, 0, 10)
	deleteBefore(t, spec.Name, 0, 4)
	ctx := deadline(t, 30*time.Second)
	for name, tt := range map[string]struct {
		position, after int64
		reset, retry    bool
	}{
		"past the end":     {position: 11, after: 11, reset: true},
		"before the start": {position: 2, after: 4},
		"inside the log":   {position: 5, after: 5, retry: true},
	} {
		var got sink
		r, err := newReader(ReaderConfig{
			Brokers: broker(t), Topic: spec.Name, Handle: got.handle, Registerer: prometheus.NewRegistry(),
		})
		if err != nil {
			t.Fatal(err)
		}
		cl, err := r.client()
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		run, cancel := context.WithCancel(ctx)
		defer cancel()
		r.cancel, r.behind = cancel, map[int32]bool{}
		// The metadata first, so that the client knows the broker.
		if _, err := r.metadata(run, cl, 0); err != nil {
			t.Fatal(err)
		}
		c := &cursor{cl: cl, leader: 1, position: tt.position, placed: true}
		retry := r.outOfRange(run, c)
		fatal := r.fatal
		if errors.Is(fatal, ErrLogReset) != tt.reset || (retry != nil) != tt.retry || c.position != tt.after {
			t.Errorf("%s: fatal %v, retry %v, position %d", name, fatal, retry, c.position)
		}
	}
}
