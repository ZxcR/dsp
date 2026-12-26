package kafka

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"dsp-lab/platform/config"
)

func producerOf(t *testing.T, spec Topic, opts ...kgo.Opt) *Producer {
	t.Helper()
	p, err := newProducer(broker(t), spec, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	return p
}

func messages(from, to int) []Message {
	var out []Message
	for i := from; i < to; i++ {
		s := strconv.Itoa(i)
		out = append(out, Message{Key: []byte("k" + s), Value: []byte(s)})
	}
	return out
}

func produce(t *testing.T, p *Producer, msgs []Message) {
	t.Helper()
	if err := p.Produce(deadline(t, 30*time.Second), msgs...); err != nil {
		t.Fatal(err)
	}
}

func consumerOf(t *testing.T, spec Topic, group string, h Handler) (*Consumer, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	c, err := newConsumer(ConsumerConfig{
		Brokers: broker(t), Group: group, Topic: spec.Name, Handle: h, Registerer: reg, Now: time.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, reg
}

// running is a consumer in its own goroutine.
type running struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func start(t *testing.T, c *Consumer) *running {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	r := &running{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		r.err = c.Run(ctx)
	}()
	t.Cleanup(func() { r.stop(t) })
	return r
}

func (r *running) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

func (r *running) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	_ = r.wait(t)
}

// feed returns a handler that passes every batch to the channel and succeeds.
func feed() (Handler, chan []Message) {
	ch := make(chan []Message, 1000)
	return func(_ context.Context, b []Message) error { ch <- b; return nil }, ch
}

// take reads batches until n messages arrived.
func take(t *testing.T, ch chan []Message, n int) []string {
	t.Helper()
	var values []string
	for len(values) < n {
		select {
		case b := <-ch:
			for _, m := range b {
				values = append(values, string(m.Value))
			}
		case <-time.After(60 * time.Second):
			t.Fatalf("got %d of %d messages", len(values), n)
		}
	}
	slices.Sort(values)
	return values
}

func want(from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, strconv.Itoa(i))
	}
	slices.Sort(out)
	return out
}

func committed(t *testing.T, group, topic string) map[int32]int64 {
	t.Helper()
	offsets, err := admin(t).FetchOffsets(deadline(t, 30*time.Second), group)
	if err != nil {
		t.Fatal(err)
	}
	out := map[int32]int64{}
	for p, o := range offsets[topic] {
		out[p] = o.At
	}
	return out
}

func total(m map[int32]int64) (n int64) {
	for v := range maps.Values(m) {
		n += v
	}
	return n
}

func TestWriteReadResume(t *testing.T) {
	spec := testTopic(t, 3)
	p := producerOf(t, spec)
	produce(t, p, messages(0, 20))

	handle, got := feed()
	first, _ := consumerOf(t, spec, spec.Name, handle)
	r := start(t, first)
	if values := take(t, got, 20); !slices.Equal(values, want(0, 20)) {
		t.Fatalf("got %v", values)
	}
	r.stop(t)
	if !errors.Is(r.err, context.Canceled) {
		t.Errorf("Run returned %v", r.err)
	}
	if n := total(committed(t, spec.Name, spec.Name)); n != 20 {
		t.Fatalf("committed %d, want 20", n)
	}

	produce(t, p, messages(20, 30))
	handle, got = feed()
	second, _ := consumerOf(t, spec, spec.Name, handle)
	start(t, second)
	if values := take(t, got, 10); !slices.Equal(values, want(20, 30)) {
		t.Fatalf("after restart got %v", values)
	}
}

func TestFailedBatchIsNotCommittedAndComesAgain(t *testing.T) {
	spec := testTopic(t, 1)
	produce(t, producerOf(t, spec), messages(0, 5))

	fail := errors.New("storage is down")
	var seen []string
	failing := true
	c, _ := consumerOf(t, spec, spec.Name, Handler(func(_ context.Context, b []Message) error {
		for _, m := range b {
			seen = append(seen, string(m.Value))
		}
		if failing {
			return fmt.Errorf("write: %w", fail)
		}
		return nil
	}))
	if err := c.Run(deadline(t, 60*time.Second)); !errors.Is(err, fail) {
		t.Fatalf("Run returned %v", err)
	}
	if got := committed(t, spec.Name, spec.Name); len(got) != 0 {
		t.Fatalf("committed after a failure: %v", got)
	}

	// The same consumer, run again, must not skip the failed batch.
	failed := slices.Clone(seen)
	seen, failing = nil, false
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	handle := c.cfg.Handle
	c.cfg.Handle = func(hctx context.Context, b []Message) error {
		defer cancel() // stop by ctx: the processed batch is still committed
		return handle(hctx, b)
	}
	if err := c.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	if !slices.Equal(seen, failed) || len(seen) != 5 {
		t.Fatalf("first %v, again %v", failed, seen)
	}
	if got := committed(t, spec.Name, spec.Name); total(got) != 5 {
		t.Fatalf("committed %v, want 5", got)
	}
}

func TestRebalanceLosesNothing(t *testing.T) {
	spec := testTopic(t, 4)
	p := producerOf(t, spec)
	produce(t, p, messages(0, 200))

	// The first consumer holds its first batch while the second one joins.
	aFeed, aGot := feed()
	holding, release := make(chan struct{}), make(chan struct{})
	held := false
	a, aReg := consumerOf(t, spec, spec.Name, func(ctx context.Context, batch []Message) error {
		if !held {
			held = true
			close(holding)
			<-release
		}
		return aFeed(ctx, batch)
	})
	blocked := make(chan struct{}, 10)
	a.opts = []kgo.Opt{kgo.OnPartitionsCallbackBlocked(func(context.Context, *kgo.Client) { blocked <- struct{}{} })}
	ra := start(t, a)
	<-holding

	bHandle, bGot := feed()
	b, bReg := consumerOf(t, spec, spec.Name, bHandle)
	assigned := make(chan []int32, 10)
	b.onAssigned = func(p []int32) { assigned <- p }
	start(t, b)

	var all []string
	fromB := 0
	collect := func(batch []Message) {
		for _, m := range batch {
			all = append(all, string(m.Value))
		}
	}
	// Either the rebalance waits for the batch, or (wrongly) the second
	// consumer already reads what the first one has not committed.
	select {
	case <-blocked:
	case batch := <-bGot:
		fromB += len(batch)
		collect(batch)
	case <-time.After(60 * time.Second):
		t.Fatal("no rebalance")
	}
	close(release)
	for n := 0; n == 0; {
		select {
		case partitions := <-assigned:
			n = len(partitions)
		case <-time.After(60 * time.Second):
			t.Fatal("the second consumer got no partitions")
		}
	}
	produce(t, p, messages(200, 400))

	seen := func() int {
		distinct := slices.Clone(all)
		slices.Sort(distinct)
		return len(slices.Compact(distinct))
	}
	for seen() < 400 {
		select {
		case batch := <-aGot:
			collect(batch)
		case batch := <-bGot:
			fromB += len(batch)
			collect(batch)
		case <-time.After(60 * time.Second):
			t.Fatalf("got %d of 400", seen())
		}
	}
	slices.Sort(all)
	// Exactly once: a batch is committed before its partition moves.
	if !slices.Equal(all, want(0, 400)) {
		t.Fatalf("lost or repeated messages: %d handled, %d distinct", len(all), len(slices.Compact(all)))
	}
	if fromB == 0 {
		t.Error("the second consumer handled nothing")
	}

	// The partitions that moved away are gone from the metrics of the first.
	a.lag.publish(time.Now(), nil, nil)
	b.lag.publish(time.Now(), nil, nil)
	aParts, bParts := series(t, aReg, "kafka_consumer_lag_messages"), series(t, bReg, "kafka_consumer_lag_messages")
	if len(aParts) != 2 || len(bParts) != 2 {
		t.Errorf("series: first %v, second %v; want 2 and 2", aParts, bParts)
	}
	ra.stop(t)
	if left := series(t, aReg, "kafka_consumer_lag_messages"); len(left) != 0 {
		t.Errorf("a stopped consumer keeps series %v", left)
	}
}

// series returns the values of a metric by partition label.
func series(t *testing.T, reg *prometheus.Registry, name string) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			var partition string
			for _, l := range m.GetLabel() {
				if l.GetName() == "partition" {
					partition = l.GetValue()
				}
			}
			out[partition] = m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
	}
	return out
}

func TestLag(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	at := func(d time.Duration, from, to int) []Message {
		msgs := messages(from, to)
		for i := range msgs {
			msgs[i].Time = t0.Add(d)
		}
		return msgs
	}
	// Three records before the consumer starts: it has never been up to date.
	produce(t, p, at(-time.Hour, 0, 3))

	entered, release := make(chan int, 10), make(chan struct{})
	c, reg := consumerOf(t, spec, spec.Name, Handler(func(ctx context.Context, b []Message) error {
		entered <- len(b)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	c.cfg.Now = clock.now
	c.lag.now = clock.now
	c.lagInterval = time.Hour // the test refreshes by hand
	refreshed := signalRefresh(c)
	start(t, c)
	await := func() {
		t.Helper()
		select {
		case <-entered:
		case <-time.After(60 * time.Second):
			t.Fatal("the handler was not called")
		}
	}
	adm := admin(t)
	check := func(step string, messages, seconds float64) {
		t.Helper()
		c.refreshLag(deadline(t, 30*time.Second), adm)
		m := series(t, reg, "kafka_consumer_lag_messages")
		s := series(t, reg, "kafka_consumer_lag_seconds")
		if m["0"] != messages || s["0"] != seconds || len(m) != 1 {
			t.Errorf("%s: messages %v seconds %v, want %v and %v", step, m, s, messages, seconds)
		}
	}

	await() // the handler hangs on the first batch
	awaitSignal(t, refreshed, "refresh after the assignment")
	check("hung handler", 3, 3600)
	produce(t, p, at(time.Minute, 3, 5))
	clock.set(t0.Add(2 * time.Minute))
	check("end moves while the handler hangs", 5, 3720)

	release <- struct{}{}
	await() // the second batch: the first one is committed
	check("after one commit", 2, 60)
	release <- struct{}{}

	produce(t, p, at(2*time.Minute, 5, 6))
	await() // so the second batch is committed
	clock.set(t0.Add(3 * time.Minute))
	check("pending record", 1, 60)
	release <- struct{}{}
}

func TestLagIsZeroWhenCaughtUp(t *testing.T) {
	spec := testTopic(t, 2)
	produce(t, producerOf(t, spec), messages(0, 6))
	handle, got := feed()
	c, reg := consumerOf(t, spec, spec.Name, handle)
	c.lagInterval = time.Hour
	r := start(t, c)
	take(t, got, 6)
	r.stop(t) // the commit is done once Run returned

	c.lag.assign([]int32{0, 1})
	cl, err := c.newClient(newSession())
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown(cl)
	c.refreshLag(deadline(t, 30*time.Second), kadm.NewClient(cl))
	for _, name := range []string{"kafka_consumer_lag_messages", "kafka_consumer_lag_seconds"} {
		s := series(t, reg, name)
		if len(s) != 2 || s["0"] != 0 || s["1"] != 0 {
			t.Errorf("%s = %v, want zeros", name, s)
		}
	}
}

func TestDeletedPositionIsReported(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	produce(t, p, messages(0, 2))
	handle, got := feed()
	c, _ := consumerOf(t, spec, spec.Name, handle)
	r := start(t, c)
	take(t, got, 2)
	r.stop(t)

	produce(t, p, messages(2, 10))
	offsets := kadm.Offsets{}
	offsets.AddOffset(spec.Name, 0, 6, -1)
	resp, err := admin(t).DeleteRecords(deadline(t, 30*time.Second), offsets)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Run(deadline(t, 60*time.Second)); !errors.Is(err, ErrPositionLost) {
		t.Fatalf("Run returned %v, want ErrPositionLost", err)
	}
	select {
	case b := <-got:
		t.Errorf("handled %d messages past the gap", len(b))
	default:
	}
}

const secretKey, secretValue = "user-7f3a9c", "body-5b1e02"

func failsInTime(t *testing.T, p *Producer, msgs ...Message) error {
	t.Helper()
	started := time.Now()
	err := p.Produce(deadline(t, time.Second), msgs...)
	if err == nil {
		t.Fatal("no error")
	}
	if took := time.Since(started); took > 3*time.Second {
		t.Errorf("returned after %v, deadline 1s", took)
	}
	for _, secret := range []string{secretKey, secretValue} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the error contains %q: %v", secret, err)
		}
	}
	return err
}

func secretMessage() Message {
	return Message{Key: []byte(secretKey), Value: []byte(secretValue)}
}

func TestProduceToClosedPort(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{Events, Bids} {
		p, err := NewProducer(addr, name)
		if err != nil {
			t.Fatal(err)
		}
		_ = failsInTime(t, p, secretMessage(), secretMessage())
		if err := p.Ping(deadline(t, time.Second)); err == nil {
			t.Error("Ping succeeded")
		}
		started := time.Now()
		_ = p.Close(deadline(t, time.Second))
		if took := time.Since(started); took > 5*time.Second {
			t.Errorf("Close took %v", took)
		}
	}
}

func TestProduceNeedsADeadline(t *testing.T) {
	p, err := NewProducer("127.0.0.1:1", Events)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	if err := p.Produce(context.Background(), secretMessage()); err == nil {
		t.Fatal("accepted a context without a deadline")
	}
}

func TestProduceToHungBroker(t *testing.T) {
	for _, acks := range []Acks{AcksAll, AcksLeader} {
		t.Run(fmt.Sprint("acks ", acks), func(t *testing.T) {
			spec := testTopic(t, 1)
			spec.Acks = acks
			// One record fills the buffer, so the second call meets a full one.
			p := producerOf(t, spec, kgo.MaxBufferedRecords(1))
			produce(t, p, messages(0, 1)) // connected, topic known

			pause(t)
			if err := failsInTime(t, p, secretMessage()); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got %v", err)
			}
			if spec.Acks == AcksAll && p.cl.BufferedProduceRecords() != 1 {
				t.Fatalf("buffered %d records, the test needs a full buffer", p.cl.BufferedProduceRecords())
			}
			_ = failsInTime(t, p, secretMessage()) // full buffer
			if err := p.Ping(deadline(t, time.Second)); err == nil {
				t.Error("Ping succeeded")
			}

			started := time.Now()
			err := p.Close(deadline(t, time.Second))
			if took := time.Since(started); took > 5*time.Second {
				t.Errorf("Close took %v", took)
			}
			if err == nil || !strings.Contains(err.Error(), "records not confirmed") {
				t.Errorf("Close returned %v", err)
			}
		})
	}
}

// The consumer stops in bounded time while the broker hangs, wherever the hang
// catches it.
func TestConsumerStopsWhileBrokerHangs(t *testing.T) {
	// closing is what the client may take to close after it left the group.
	const closing, margin = time.Second, 2 * time.Second
	down := errors.New("storage is down")
	for name, tt := range map[string]struct {
		committed bool          // the broker hangs after the commit, not before
		handled   error         // returned by the handler
		limit     time.Duration // of the stop
		wantErr   func(error) bool
	}{
		"between polls": {
			committed: true,
			limit:     leaveTimeout + closing + margin,
			wantErr:   func(err error) bool { return errors.Is(err, context.Canceled) },
		},
		"during the commit": {
			limit: commitTimeout + leaveTimeout + closing + margin,
			wantErr: func(err error) bool {
				return errors.Is(err, context.DeadlineExceeded) && strings.Contains(err.Error(), "commit")
			},
		},
		"during the last refresh after an error": {
			handled: down,
			limit:   leaveTimeout + closing + margin,
			wantErr: func(err error) bool { return errors.Is(err, down) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			spec := testTopic(t, 1)
			produce(t, producerOf(t, spec), messages(0, 1))
			entered, release := make(chan struct{}), make(chan struct{})
			c, _ := consumerOf(t, spec, spec.Name, func(context.Context, []Message) error {
				close(entered)
				<-release
				return tt.handled
			})
			c.lagInterval = time.Hour
			committed := make(chan struct{})
			c.onCommitted = func() { close(committed) }
			r := start(t, c)
			await := func(ch chan struct{}, what string) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(60 * time.Second):
					t.Fatal("no " + what)
				}
			}
			await(entered, "batch")
			if tt.committed {
				close(release)
				await(committed, "commit")
				pause(t)
			} else {
				pause(t)
				close(release)
				// Into the request that hangs now.
				<-time.After(500 * time.Millisecond)
			}

			started := time.Now()
			r.cancel()
			err := r.wait(t)
			if took := time.Since(started); took > tt.limit {
				t.Errorf("Run took %v to stop, limit %v", took, tt.limit)
			} else {
				t.Logf("stopped in %v", took)
			}
			if !tt.wantErr(err) {
				t.Errorf("Run returned %v", err)
			}
		})
	}
}

type recordHook func(*kgo.Record)

func (h recordHook) OnProduceRecordBuffered(r *kgo.Record) { h(r) }

// A record can be sent again after Produce returned, so it must not share the
// buffers of the caller.
func TestProducerCopiesMessages(t *testing.T) {
	spec, err := Lookup(Events)
	if err != nil {
		t.Fatal(err)
	}
	var buffered []*kgo.Record
	p, err := newProducer("127.0.0.1:1", spec, kgo.WithHooks(recordHook(func(r *kgo.Record) {
		buffered = append(buffered, r)
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	msg := secretMessage()
	_ = failsInTime(t, p, msg)
	clear(msg.Key)
	clear(msg.Value)
	if len(buffered) != 1 || string(buffered[0].Key) != secretKey || string(buffered[0].Value) != secretValue {
		t.Errorf("the buffered record changed with the buffers of the caller")
	}
}

func TestProducerFollowsTheTable(t *testing.T) {
	contract := []struct {
		topic string
		acks  kgo.Acks
		codec uint8 // of the record attributes: 3 lz4, 4 zstd, 0 none
	}{
		{Events, kgo.AllISRAcks(), 3},
		{Bids, kgo.LeaderAck(), 4},
		{RequestsSample, kgo.LeaderAck(), 4},
		{CampaignUpdates, kgo.AllISRAcks(), 0},
		{AccountUpdates, kgo.AllISRAcks(), 0},
	}
	// The working topics, as kafkactl creates them.
	brokers := broker(t)
	if _, _, err := EnsureTopics(deadline(t, 30*time.Second), laptop(brokers)); err != nil {
		t.Fatal(err)
	}
	for _, tt := range contract {
		p, err := NewProducer(brokers, tt.topic)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.cl.OptValue(kgo.RequiredAcks); got != tt.acks {
			t.Errorf("%s: acks %v, want %v", tt.topic, got, tt.acks)
		}
		if got := p.cl.OptValue(kgo.DisableIdempotentWrite); got != (tt.acks == kgo.LeaderAck()) {
			t.Errorf("%s: idempotency disabled = %v", tt.topic, got)
		}
		value := rand.Text() + strings.Repeat(" compressible", 200)
		produce(t, p, []Message{{Key: []byte("k"), Value: []byte(value)}})
		if err := p.Close(deadline(t, 10*time.Second)); err != nil {
			t.Errorf("%s: %v", tt.topic, err)
		}
		partitions := map[int32]kgo.Offset{}
		for i := range int32(6) {
			partitions[i] = kgo.NewOffset().AtStart()
		}
		reader, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{tt.topic: partitions}))
		if err != nil {
			t.Fatal(err)
		}
		ctx := deadline(t, 30*time.Second)
		for found := false; !found; {
			fetches := reader.PollFetches(ctx)
			if ctx.Err() != nil {
				t.Fatalf("%s: the record was not read back", tt.topic)
			}
			for _, r := range fetches.Records() {
				if string(r.Value) == value {
					found = true
					if got := r.Attrs.CompressionType(); got != tt.codec {
						t.Errorf("%s: compression %d, want %d", tt.topic, got, tt.codec)
					}
				}
			}
		}
		reader.Close()
	}
}

func laptop(brokers string) config.Kafka {
	return config.Kafka{
		Brokers: brokers, Replication: 1, RetentionBytes: 1 << 30,
		Partitions: config.Partitions{Events: 6, Bids: 6, RequestsSample: 3, CampaignUpdates: 1, AccountUpdates: 1},
	}
}

func TestTopics(t *testing.T) {
	brokers := broker(t)
	ctx := deadline(t, 60*time.Second)
	adm := admin(t)
	// Names of their own: other tests use the working topics of this broker.
	prefix := "t" + strings.ToLower(rand.Text()[:8]) + "-"
	run := func(cfg config.Kafka) ([]string, []string, error) {
		topics, err := wanted(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for i := range topics {
			topics[i].name = prefix + topics[i].name
		}
		created, mismatches, err := ensure(ctx, adm, topics)
		var lines []string
		for i, name := range created {
			created[i] = strings.TrimPrefix(name, prefix)
		}
		for _, m := range mismatches {
			lines = append(lines, strings.Replace(m.String(), prefix, "", 1))
		}
		return created, lines, err
	}
	names := []string{Events, Bids, RequestsSample, CampaignUpdates, AccountUpdates, Healthcheck}

	cfg := laptop(brokers)
	created, lines, err := run(cfg)
	if err != nil || len(lines) != 0 || !slices.Equal(created, names) {
		t.Fatalf("first run: created %v, mismatches %v, error %v", created, lines, err)
	}
	created, lines, err = run(cfg)
	if err != nil || len(lines) != 0 || len(created) != 0 {
		t.Fatalf("second run: created %v, mismatches %v, error %v", created, lines, err)
	}

	described, err := adm.DescribeTopicConfigs(ctx, prefix+Events, prefix+CampaignUpdates)
	if err != nil {
		t.Fatal(err)
	}
	setting := func(topic, key string) string {
		r, err := described.On(prefix+topic, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range r.Configs {
			if c.Key == key {
				return c.MaybeValue()
			}
		}
		return ""
	}
	for _, tt := range [][3]string{
		{Events, "cleanup.policy", "delete"},
		{Events, "retention.ms", "259200000"},
		{Events, "retention.bytes", "1073741824"},
		{Events, "min.insync.replicas", "1"},
		{CampaignUpdates, "cleanup.policy", "compact"},
	} {
		if got := setting(tt[0], tt[1]); got != tt[2] {
			t.Errorf("%s %s = %q, want %q", tt[0], tt[1], got, tt[2])
		}
	}

	other := cfg
	other.Partitions.Events = 12
	other.RetentionBytes = 0 // the cluster profile: no size limit
	created, lines, err = run(other)
	if err != nil || len(created) != 0 {
		t.Fatalf("created %v, error %v", created, err)
	}
	wantLines := []string{
		"topic events, parameter partitions: expected 12, got 6",
		"topic events, parameter retention.bytes: expected -1, got 1073741824",
		"topic bids, parameter retention.bytes: expected -1, got 1073741824",
		"topic requests.sample, parameter retention.bytes: expected -1, got 1073741824",
	}
	if !slices.Equal(lines, wantLines) {
		t.Errorf("mismatches:\n%s", strings.Join(lines, "\n"))
	}
	// Nothing was changed.
	if _, lines, err = run(cfg); err != nil || len(lines) != 0 {
		t.Errorf("after the report: %v, %v", lines, err)
	}
}

func TestReplicationThree(t *testing.T) {
	cfg := laptop("x:1")
	cfg.Replication = 3
	cfg.RetentionBytes = 0
	topics, err := wanted(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range topics {
		if w.replicas != 3 || w.configs["min.insync.replicas"] != "2" {
			t.Errorf("%s: replicas %d, min.insync.replicas %s", w.name, w.replicas, w.configs["min.insync.replicas"])
		}
	}
}

func TestBadSettings(t *testing.T) {
	cases := map[string]func(*config.Kafka){
		"kafka.replication":     func(c *config.Kafka) { c.Replication = 0 },
		"kafka.partitions.bids": func(c *config.Kafka) { c.Partitions.Bids = 0 },
		"kafka.brokers":         func(c *config.Kafka) { c.Brokers = "" },
		"empty address":         func(c *config.Kafka) { c.Brokers = "a:1," },
		"retention_bytes":       func(c *config.Kafka) { c.RetentionBytes = -5 },
	}
	for want, spoil := range cases {
		cfg := laptop("127.0.0.1:1")
		spoil(&cfg)
		_, _, err := EnsureTopics(deadline(t, time.Second), cfg)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
	}
	for _, name := range []string{"nope", Healthcheck} {
		if _, err := NewProducer("127.0.0.1:1", name); err == nil {
			t.Errorf("a producer of %q", name)
		}
		if _, err := NewConsumer(ConsumerConfig{Brokers: "127.0.0.1:1", Topic: name}); err == nil {
			t.Errorf("a consumer of %q", name)
		}
	}
	if _, err := NewConsumer(ConsumerConfig{Brokers: "127.0.0.1:1", Topic: Events}); err == nil {
		t.Error("a consumer without a handler")
	}
}

func TestTwoConsumersShareARegistry(t *testing.T) {
	reg := prometheus.NewRegistry()
	for _, topic := range []string{Events, CampaignUpdates} {
		_, err := NewConsumer(ConsumerConfig{
			Brokers: "127.0.0.1:1", Group: "g", Topic: topic, Registerer: reg, Now: time.Now,
			Handle: func(context.Context, []Message) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestHealth(t *testing.T) {
	brokers := broker(t)
	ctx := deadline(t, 60*time.Second)
	if _, _, err := EnsureTopics(ctx, laptop(brokers)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Health(ctx, brokers); err != nil {
			t.Fatal(err)
		}
	}
	pinger, err := NewPinger(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer pinger.Close()
	if err := pinger.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	pause(t)
	started := time.Now()
	if err := Health(deadline(t, time.Second), brokers); err == nil {
		t.Error("Health succeeded with a hung broker")
	}
	if err := pinger.Ping(deadline(t, time.Second)); err == nil {
		t.Error("Ping succeeded with a hung broker")
	}
	if took := time.Since(started); took > 6*time.Second {
		t.Errorf("took %v", took)
	}
}

// signalRefresh reports every finished lag refresh.
func signalRefresh(c *Consumer) chan struct{} {
	ch := make(chan struct{}, 100)
	c.onRefresh = func() { ch <- struct{}{} }
	return ch
}

func awaitSignal(t *testing.T, ch chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(60 * time.Second):
		t.Fatal("no " + what)
	}
}

func TestLagAfterAssignmentAndOnEveryTick(t *testing.T) {
	for name, interval := range map[string]time.Duration{"assignment": time.Hour, "tick": 50 * time.Millisecond} {
		spec := testTopic(t, 1)
		produce(t, producerOf(t, spec), messages(0, 2))
		release := make(chan struct{})
		c, reg := consumerOf(t, spec, spec.Name, Handler(func(context.Context, []Message) error {
			<-release
			return nil
		}))
		c.lagInterval = interval
		refreshed := signalRefresh(c)
		r := start(t, c)
		awaitSignal(t, refreshed, "refresh after "+name)
		if name == "tick" {
			awaitSignal(t, refreshed, "second refresh")
		}
		if got := series(t, reg, "kafka_consumer_lag_messages"); got["0"] != 2 {
			t.Errorf("%s: %v, want 2 messages", name, got)
		}
		close(release)
		r.stop(t)
	}
}

func TestFailingHandlerKeepsItsLag(t *testing.T) {
	spec := testTopic(t, 1)
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	msgs := messages(0, 5)
	for i := range msgs {
		msgs[i].Time = t0
	}
	produce(t, producerOf(t, spec), msgs)
	clock := newTestClock(t0.Add(time.Minute))
	down := errors.New("down")
	c, reg := consumerOf(t, spec, spec.Name, Handler(func(context.Context, []Message) error { return down }))
	c.cfg.Now, c.lag.now = clock.now, clock.now
	for _, age := range []time.Duration{time.Minute, time.Hour} {
		clock.set(t0.Add(age))
		if err := c.Run(deadline(t, 60*time.Second)); !errors.Is(err, down) {
			t.Fatalf("Run returned %v", err)
		}
		m := series(t, reg, "kafka_consumer_lag_messages")
		s := series(t, reg, "kafka_consumer_lag_seconds")
		if m["0"] != 5 || s["0"] != age.Seconds() {
			t.Errorf("messages %v seconds %v, want 5 and %v", m, s, age.Seconds())
		}
	}
}

// member returns the only member of the group.
func member(t *testing.T, group string) string {
	t.Helper()
	groups, err := admin(t).DescribeGroups(deadline(t, 30*time.Second), group)
	if err != nil {
		t.Fatal(err)
	}
	members := groups[group].Members
	if len(members) != 1 {
		t.Fatalf("%d members in %s", len(members), group)
	}
	return members[0].MemberID
}

// remove takes the member out of the group behind its back.
func remove(t *testing.T, group, memberID string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	req := kmsg.NewPtrLeaveGroupRequest()
	req.Group = group
	req.MemberID = memberID
	m := kmsg.NewLeaveGroupRequestMember()
	m.MemberID = memberID
	req.Members = append(req.Members, m)
	resp, err := req.RequestWith(deadline(t, 30*time.Second), cl)
	if err == nil {
		err = kerr.ErrorForCode(resp.ErrorCode)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestCommitFailureIsReturned(t *testing.T) {
	spec := testTopic(t, 1)
	produce(t, producerOf(t, spec), messages(0, 3))
	c, _ := consumerOf(t, spec, spec.Name, Handler(func(context.Context, []Message) error {
		remove(t, spec.Name, member(t, spec.Name))
		return nil
	}))
	err := c.Run(deadline(t, 60*time.Second))
	if !errors.Is(err, kerr.UnknownMemberID) || !strings.Contains(err.Error(), "commit") {
		t.Fatalf("Run returned %v", err)
	}
	if got := committed(t, spec.Name, spec.Name); len(got) != 0 {
		t.Errorf("committed %v", got)
	}
}

func TestReadErrorIsReturnedAndLostSeriesRemoved(t *testing.T) {
	spec := testTopic(t, 1)
	produce(t, producerOf(t, spec), messages(0, 3))
	handle, got := feed()
	c, reg := consumerOf(t, spec, spec.Name, handle)
	c.opts = []kgo.Opt{kgo.HeartbeatInterval(100 * time.Millisecond)}
	r := start(t, c)
	take(t, got, 3)
	remove(t, spec.Name, member(t, spec.Name))
	err := r.wait(t)
	var session *kgo.ErrGroupSession
	if !errors.As(err, &session) || errors.Is(err, ErrPositionLost) {
		t.Fatalf("Run returned %v", err)
	}
	if left := series(t, reg, "kafka_consumer_lag_messages"); len(left) != 0 {
		t.Errorf("series of partitions taken away: %v", left)
	}
}

func TestPartlyRejectedBatch(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	big := make([]byte, 2<<20) // over the largest batch a broker takes
	_, _ = rand.Read(big)
	for _, msgs := range [][]Message{
		{{Value: []byte("a")}, {Value: big}, {Value: []byte("b")}},
		{{Value: big}, {Value: []byte("c")}},
	} {
		err := p.Produce(deadline(t, 30*time.Second), msgs...)
		want := fmt.Sprintf("%d of %d records confirmed", len(msgs)-1, len(msgs))
		if !errors.Is(err, kerr.MessageTooLarge) || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want %q and MessageTooLarge", err, want)
		}
	}
}

// With acks=1 the short deadline of one caller must not fail the others.
func TestShortDeadlinesDoNotFailNeighbours(t *testing.T) {
	spec := testTopic(t, 1)
	spec.Acks = AcksLeader
	p := producerOf(t, spec)
	produce(t, p, messages(0, 1))
	const calls = 3000
	errs := make(chan error, calls)
	var wg sync.WaitGroup
	for i := range calls {
		short := i%3 == 0
		d := 30 * time.Second
		if short {
			d = 300 * time.Microsecond
		}
		ctx := deadline(t, d)
		wg.Go(func() {
			if err := p.Produce(ctx, messages(i, i+1)...); err != nil && !short {
				errs <- err
			}
		})
	}
	wg.Wait()
	if n := len(errs); n > 0 {
		t.Errorf("%d calls with a normal deadline failed, first: %v", n, <-errs)
	}
}

func TestDoneContextSendsNothing(t *testing.T) {
	for _, acks := range []Acks{AcksAll, AcksLeader} {
		spec := testTopic(t, 1)
		spec.Acks = acks
		buffered := 0
		p := producerOf(t, spec, kgo.WithHooks(recordHook(func(*kgo.Record) { buffered++ })))
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		cancel()
		if err := p.Produce(ctx, secretMessage()); !errors.Is(err, context.Canceled) {
			t.Errorf("acks %d: %v", acks, err)
		}
		if buffered != 0 {
			t.Errorf("acks %d: the record was buffered", acks)
		}
	}
}

func TestConcurrentEnsure(t *testing.T) {
	brokers := broker(t)
	topics, err := wanted(laptop(brokers))
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		prefix := "r" + strings.ToLower(rand.Text()[:8]) + "-"
		own := slices.Clone(topics)
		for i := range own {
			own[i].name = prefix + topics[i].name
		}
		var wg sync.WaitGroup
		var created [2][]string
		for i := range 2 {
			adm, ctx := admin(t), deadline(t, 60*time.Second)
			wg.Go(func() {
				names, mismatches, err := ensure(ctx, adm, own)
				if err != nil || len(mismatches) != 0 {
					t.Errorf("run %d: %v %v", i, mismatches, err)
				}
				created[i] = names
			})
		}
		wg.Wait()
		if n := len(created[0]) + len(created[1]); n != len(own) {
			t.Errorf("%d topics created by both runs, want %d", n, len(own))
		}
	}
}

// The listing is stale: the topic appeared after it. It is still compared.
func TestTopicCreatedMeanwhile(t *testing.T) {
	spec := testTopic(t, 2)
	other := "n" + strings.ToLower(rand.Text()[:8])
	configs := map[string]string{"cleanup.policy": "delete"}
	created, mismatches, err := reconcile(deadline(t, 30*time.Second), admin(t), []wantedTopic{
		{name: spec.Name, partitions: 3, replicas: 1, configs: configs},
		{name: other, partitions: 1, replicas: 1, configs: configs},
	}, nil)
	if err != nil || !slices.Equal(created, []string{other}) {
		t.Fatalf("created %v, error %v", created, err)
	}
	if !slices.Equal(mismatches, []Mismatch{{spec.Name, "partitions", "3", "2"}}) {
		t.Errorf("mismatches %v", mismatches)
	}
}
