package kafka

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// lagNow is what the reader publishes now: messages and seconds by partition.
func lagNow(t *testing.T, r *reading) (messages, seconds map[string]float64) {
	t.Helper()
	return series(t, r.reg, "kafka_consumer_lag_messages"), series(t, r.reg, "kafka_consumer_lag_seconds")
}

func noLag(t *testing.T, r *reading, partitions ...string) bool {
	t.Helper()
	m, s := lagNow(t, r)
	want := map[string]float64{}
	for _, p := range partitions {
		want[p] = 0
	}
	return maps.Equal(m, want) && maps.Equal(s, want)
}

// often makes the lag be brought up to date so often that a test can wait for it.
func often(r *Reader) { r.lagInterval = 20 * time.Millisecond }

// holdAt leaves without an answer every fetch from offset end or later: what the
// reader says then is what it has learned on the way there.
func holdAt(end int64) func(*Reader) {
	return func(r *Reader) {
		often(r)
		r.send = func(ctx context.Context, cl *kgo.Client, partition, broker int32, req kmsg.Request) (kmsg.Response, error) {
			if f, ok := req.(*kmsg.FetchRequest); ok && f.Topics[0].Partitions[0].FetchOffset >= end {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return sendRequest(ctx, cl, partition, broker, req)
		}
	}
}

// fillAt writes the numbers [from, to) with a record time of ago.
func fillAt(t *testing.T, p *Producer, partition int32, ago time.Duration, from, to int) {
	t.Helper()
	msgs := messages(from, to)
	for i := range msgs {
		msgs[i].Time = time.Now().Add(-ago)
	}
	if err := p.ProduceTo(deadline(t, 60*time.Second), partition, msgs...); err != nil {
		t.Fatal(err)
	}
}

func TestReaderLagWhileTheHandlerHangs(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	fillAt(t, p, 0, time.Hour, 0, 3)
	release := make(chan struct{})
	entered := make(chan struct{}, 10)
	var got sink
	r := startReader(t, broker(t), spec.Name, nil, func(ctx context.Context, b []Message) error {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return nil
		}
		return got.handle(ctx, b)
	}, often)
	awaitSignal(t, entered, "the handler")

	// Nothing has been handled: the lag is seen before the first end. Its
	// seconds are the age of the oldest record that waits, and grow although
	// no request is made while Handle runs.
	m, s := lagNow(t, r)
	if m["0"] != 3 || s["0"] < 3600 || s["0"] > 3700 || r.isCaughtUp() {
		t.Fatalf("messages %v, seconds %v, caught up %v", m, s, r.isCaughtUp())
	}
	await(t, "the seconds to grow", func() bool {
		_, now := lagNow(t, r)
		return now["0"] >= s["0"]+0.3
	})

	close(release)
	r.awaitCaughtUp(t)
	await(t, "no lag", func() bool { return noLag(t, r, "0") })

	r.stop(t)
	if m, s := lagNow(t, r); len(m) != 0 || len(s) != 0 {
		t.Errorf("a stopped reader keeps series %v, %v", m, s)
	}
}

// Handle is never called twice at once: what another partition has got waits
// for the one that hangs, and counts as its lag.
func TestReaderLagOfAPartitionThatWaitsForTheHandler(t *testing.T) {
	spec := testTopic(t, 2)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 1)
	release, entered := make(chan struct{}), make(chan struct{}, 10)
	r := startReader(t, broker(t), spec.Name, nil, func(ctx context.Context, _ []Message) error {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}, often)
	awaitSignal(t, entered, "the handler")
	fillAt(t, p, 1, time.Hour, 1, 3)
	await(t, "the lag of the waiting partition", func() bool {
		m, s := lagNow(t, r)
		return m["1"] == 2 && s["1"] >= 3600
	})
	close(release)
	await(t, "no lag", func() bool { return noLag(t, r, "0", "1") })
}

func TestReaderLagWhileAPartitionDoesNotAnswer(t *testing.T) {
	for name, tt := range map[string]struct {
		state     sickness
		fromStart bool
	}{
		"no leader from the start": {leaderless, true},
		"hung from the start":      {hung, true},
		"no leader while reading":  {leaderless, false},
		"hung while reading":       {hung, false},
	} {
		t.Run(name, func(t *testing.T) {
			spec := testTopic(t, 2)
			p := producerOf(t, spec)
			fill(t, p, 0, 0, 2)
			fill(t, p, 1, 2, 4)
			var got sink
			var ill atomic.Int32
			if tt.fromStart {
				ill.Store(int32(tt.state))
			}
			r := startReader(t, broker(t), spec.Name, nil, got.handle, often, func(r *Reader) {
				infect(r, &ill, make(chan struct{}, 1))
			})
			if !tt.fromStart {
				r.awaitCaughtUp(t)
				await(t, "no lag", func() bool { return noLag(t, r, "0", "1") })
				ill.Store(int32(tt.state))
			}
			var first float64
			await(t, "the lag of the silent partition", func() bool {
				_, s := lagNow(t, r)
				first = s["1"]
				return first > 0
			})
			await(t, "its seconds to grow", func() bool {
				_, s := lagNow(t, r)
				return s["1"] >= first+0.3
			})
			await(t, "no lag of the healthy partition", func() bool {
				m, s := lagNow(t, r)
				return m["0"] == 0 && s["0"] == 0
			})

			fill(t, p, 1, 4, 5)
			ill.Store(int32(healthy))
			await(t, "no lag again", func() bool { return len(got.all()) == 5 && noLag(t, r, "0", "1") })
		})
	}
}

// Real silence of Kafka: of a reader that has caught up, and of one that starts.
func TestReaderLagWhileKafkaIsSilent(t *testing.T) {
	spec := testTopic(t, 1)
	p := producerOf(t, spec)
	fill(t, p, 0, 0, 3)
	var got, other, third sink
	running := startReader(t, broker(t), spec.Name, nil, got.handle, often)
	running.awaitCaughtUp(t)
	await(t, "no lag", func() bool { return noLag(t, running, "0") })

	var placed, unplaced *reading
	parent := t // the readers outlive the pause
	t.Run("paused", func(t *testing.T) {
		pause(t)
		// With offsets the partitions are known before Kafka tells them.
		placed = startReader(parent, brokerAddr, spec.Name, map[int32]int64{0: 3}, other.handle, often)
		unplaced = startReader(parent, brokerAddr, spec.Name, nil, third.handle, often)
		for name, r := range map[string]*reading{"running": running, "starting": placed} {
			var first float64
			await(t, "the lag of the reader "+name, func() bool {
				_, s := lagNow(t, r)
				first = s["0"]
				return first > 0
			})
			await(t, "its seconds to grow: "+name, func() bool {
				_, s := lagNow(t, r)
				return s["0"] >= first+1
			})
		}
		if m, s := lagNow(t, unplaced); len(m) != 0 || len(s) != 0 {
			t.Errorf("partitions from nowhere: %v, %v", m, s)
		}
	})
	fill(t, p, 0, 3, 4)
	for name, r := range map[string]*reading{"running": running, "placed": placed, "unplaced": unplaced} {
		await(t, "no lag of the reader "+name, func() bool {
			return noLag(t, r, "0")
		})
	}
	if n := len(got.all()); n != 4 {
		t.Errorf("%d messages", n)
	}
}

// Offsets between the last message and the end that carry no message are not
// lag: here the marker of a transaction.
func TestReaderLagPastControlRecords(t *testing.T) {
	spec := testTopic(t, 1)
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker(t)), kgo.TransactionalID(spec.Name),
		kgo.DefaultProduceTopic(spec.Name))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := deadline(t, 60*time.Second)
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, kgo.StringRecord("7")).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	for name, offsets := range map[string]map[int32]int64{"from the start": nil, "from the marker": {0: 1}} {
		t.Run(name, func(t *testing.T) {
			var got sink
			r := startReader(t, broker(t), spec.Name, offsets, got.handle, holdAt(2))
			r.awaitCaughtUp(t)
			if !noLag(t, r, "0") {
				m, s := lagNow(t, r)
				t.Errorf("messages %v, seconds %v", m, s)
			}
		})
	}
}

// readsNothing checks what a reader that has ended by itself leaves behind: no
// lag, which nothing would update, and kafka_reader_up at 0.
func readsNothing(t *testing.T, r *reading) {
	t.Helper()
	if m, s := lagNow(t, r); len(m) != 0 || len(s) != 0 {
		t.Errorf("series of a reader that has ended: messages %v, seconds %v", m, s)
	}
	if up := series(t, r.reg, "kafka_reader_up"); up[""] != 0 || len(up) != 1 {
		t.Errorf("kafka_reader_up = %v", up)
	}
}

func TestReaderLagIsGoneAfterAnErrorOfTheHandler(t *testing.T) {
	spec := testTopic(t, 1)
	fillAt(t, producerOf(t, spec), 0, time.Hour, 0, 3)
	bad := errors.New("bad")
	r := startReader(t, broker(t), spec.Name, nil, func(context.Context, []Message) error { return bad })
	if err := r.wait(t); !errors.Is(err, bad) {
		t.Fatal(err)
	}
	readsNothing(t, r)
}

// The topic is recreated under a reader that has caught up: its lag was 0. The
// next reader of the program shows its lag in the same registry.
func TestReaderLagAfterAReset(t *testing.T) {
	spec := testTopic(t, 1)
	fill(t, producerOf(t, spec), 0, 0, 3)
	var got sink
	r := startReader(t, broker(t), spec.Name, nil, got.handle, often)
	r.awaitCaughtUp(t)
	await(t, "no lag", func() bool { return noLag(t, r, "0") })
	recreate(t, spec.Name)
	if err := r.wait(t); !errors.Is(err, ErrLogReset) {
		t.Fatal(err)
	}
	readsNothing(t, r)

	fillAt(t, producerOf(t, spec), 0, time.Hour, 0, 2)
	release := make(chan struct{})
	next := startReaderOn(t, r.reg, broker(t), spec.Name, nil, func(ctx context.Context, _ []Message) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}, often)
	await(t, "the lag of the next reader", func() bool {
		m, s := lagNow(t, next)
		return m["0"] == 2 && s["0"] >= 3600
	})
	close(release)
	await(t, "no lag of the next reader", func() bool { return noLag(t, next, "0") })
}

// The offsets of a snapshot that this log never had: past the end, or of a
// partition that is not there.
func TestReaderLagOfOffsetsOfAnotherLog(t *testing.T) {
	spec := testTopic(t, 1)
	fill(t, producerOf(t, spec), 0, 0, 3)
	for name, offsets := range map[string]map[int32]int64{"past the end": {0: 5}, "no such partition": {5: 1}} {
		t.Run(name, func(t *testing.T) {
			var got sink
			r := startReader(t, broker(t), spec.Name, offsets, got.handle)
			if err := r.wait(t); !errors.Is(err, ErrLogReset) {
				t.Fatal(err)
			}
			readsNothing(t, r)
		})
	}
}

// Consumers and readers of different topics share the metrics of a program.
func TestReaderAndConsumerShareTheLagMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	handle := func(context.Context, []Message) error { return nil }
	if _, err := NewConsumer(ConsumerConfig{
		Brokers: "localhost:9092", Group: "g", Topic: Events, Handle: handle, Registerer: reg, Now: time.Now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewReader(ReaderConfig{
		Brokers: "localhost:9092", Topic: CampaignUpdates, Handle: handle, Registerer: reg,
	}); err != nil {
		t.Fatal(err)
	}
}
