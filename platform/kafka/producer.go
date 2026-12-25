package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Limits of what a producer keeps in memory while Kafka has not confirmed it.
const (
	maxBufferedRecords = 50_000
	maxBufferedBytes   = 64 << 20
	// How long an acks=1 record may wait in the buffer. It is checked before a
	// request and after a response, so a hung request can add its own timeout.
	recordTimeout = 10 * time.Second
)

// Message is one record of a topic.
type Message struct {
	Key   []byte
	Value []byte
	// Time is the record timestamp. When producing, zero means now.
	Time time.Time
	// Partition and Offset are set on consumed messages and ignored when
	// producing.
	Partition int32
	Offset    int64
}

// Producer writes one topic with the acks and compression of its contract.
// It is safe for concurrent use.
type Producer struct {
	cl *kgo.Client
	// Writes where ProduceTo says. A client of its own, so that the partitioning
	// by key of Produce stays the one of the library.
	direct *kgo.Client
	topic  string
	acks   Acks
}

// NewProducer creates the producer of a working topic. It does not connect:
// an unreachable Kafka shows in Produce and Ping.
func NewProducer(brokers, topic string) (*Producer, error) {
	t, err := workingTopic(topic)
	if err != nil {
		return nil, err
	}
	return newProducer(brokers, t)
}

func newProducer(brokers string, t Topic, extra ...kgo.Opt) (*Producer, error) {
	codec := kgo.NoCompression()
	switch t.Compression {
	case LZ4:
		codec = kgo.Lz4Compression()
	case Zstd:
		codec = kgo.ZstdCompression()
	}
	opts := []kgo.Opt{
		kgo.DefaultProduceTopic(t.Name),
		kgo.ProducerBatchCompression(codec),
		// No added wait: records still batch while earlier requests are in flight.
		kgo.ProducerLinger(0),
		kgo.MaxBufferedRecords(maxBufferedRecords),
		kgo.MaxBufferedBytes(maxBufferedBytes),
	}
	if t.Acks == AcksAll {
		// Idempotent writes are on by default and require all acks.
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	} else {
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite(),
			kgo.RecordDeliveryTimeout(recordTimeout))
	}
	opts = append(opts, extra...)
	cl, err := newClient(brokers, opts...)
	if err != nil {
		return nil, err
	}
	direct, err := newClient(brokers, append(opts, kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		cl.Close()
		return nil, err
	}
	return &Producer{cl: cl, direct: direct, topic: t.Name, acks: t.Acks}, nil
}

// Produce writes the messages and returns nil only when the brokers have
// confirmed every one of them. ctx must have a deadline, and Produce returns by
// it even if Kafka is down, hangs or the producer buffer is full.
//
// After an error any of the messages may still be in Kafka, or arrive later:
// the confirmation can be lost, and a request already sent cannot be taken
// back. A caller that writes again must rely on the keys to drop duplicates.
// A context that is already done sends nothing.
//
// Records of concurrent calls share batches, and franz-go fails a whole batch
// when the context of its first record ends. So the two kinds of topics differ:
//   - acks=all: the context goes to franz-go. Its end removes the records that
//     were not sent yet, which keeps down the duplicates once the caller writes
//     them again, for example from a disk spool. A healthy broker takes records
//     before a sane deadline, so neighbours do not suffer. A full buffer makes
//     Produce wait until the deadline.
//   - acks=1: callers have nothing to write again and must not fail each other,
//     so franz-go gets a context that is never canceled. A record lives until
//     it is written or for recordTimeout, and a full buffer is an immediate
//     error.
func (p *Producer) Produce(ctx context.Context, msgs ...Message) error {
	_, err := p.produce(ctx, p.cl, 0, msgs)
	return err
}

// ProduceTo is Produce into the given partition, whatever the keys are. A
// partition that the topic does not have is an error. The order between
// messages of ProduceTo and of Produce is not defined.
func (p *Producer) ProduceTo(ctx context.Context, partition int32, msgs ...Message) error {
	_, err := p.produce(ctx, p.direct, partition, msgs)
	return err
}

// PartitionEnds returns the end offset of every partition of the topic: the
// offset that the next message written there will get. It is all partitions or
// an error. ctx should have a deadline.
func (p *Producer) PartitionEnds(ctx context.Context) (map[int32]int64, error) {
	return endOffsets(ctx, kadm.NewClient(p.cl), p.topic)
}

// produce also returns the offset of the last confirmed record.
func (p *Producer) produce(ctx context.Context, cl *kgo.Client, partition int32, msgs []Message) (int64, error) {
	if _, ok := ctx.Deadline(); !ok {
		return 0, fmt.Errorf("kafka: produce %s: the context has no deadline", p.topic)
	}
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("kafka: produce %s: %w", p.topic, err)
	}
	send, sendCtx := cl.Produce, ctx
	if p.acks == AcksLeader {
		// TryProduce: with a context that never ends, Produce would wait for
		// buffer space without a limit.
		send, sendCtx = cl.TryProduce, context.WithoutCancel(ctx)
	}
	type result struct {
		offset int64
		err    error
	}
	// Buffered for every record: a promise that runs after we left never blocks.
	results := make(chan result, len(msgs))
	for _, m := range msgs {
		// Copies, because the record can outlive this call and the caller is
		// free to reuse its buffers after it.
		r := &kgo.Record{Key: slices.Clone(m.Key), Value: slices.Clone(m.Value), Timestamp: m.Time, Partition: partition} // only direct looks at it
		send(sendCtx, r, func(r *kgo.Record, err error) { results <- result{r.Offset, err} })
	}
	var (
		offset, acked int64
		first         error
	)
	for range msgs {
		select {
		case res := <-results:
			switch {
			case res.err == nil:
				acked++
				offset = res.offset
			case first == nil:
				first = res.err
			}
		case <-ctx.Done():
			return 0, fmt.Errorf("kafka: produce %s: %d of %d records confirmed: %w", p.topic, acked, len(msgs), ctx.Err())
		}
	}
	if first != nil {
		return 0, fmt.Errorf("kafka: produce %s: %d of %d records confirmed: %w", p.topic, acked, len(msgs), first)
	}
	return offset, nil
}

// Ping reports whether a broker answers. It serves /readyz.
func (p *Producer) Ping(ctx context.Context) error {
	if err := p.cl.Ping(ctx); err != nil {
		return fmt.Errorf("kafka: ping: %w", err)
	}
	return nil
}

// Close sends what is buffered until ctx is done, then closes. The error says
// how many records were not confirmed; they are dropped.
func (p *Producer) Close(ctx context.Context) error {
	flushErr := errors.Join(p.cl.Flush(ctx), p.direct.Flush(ctx))
	left := p.cl.BufferedProduceRecords() + p.direct.BufferedProduceRecords()
	p.close()
	if left > 0 {
		return fmt.Errorf("kafka: close %s: %d records not confirmed: %w", p.topic, left,
			errors.Join(flushErr, kgo.ErrClientClosed))
	}
	return nil
}

// close drops what is buffered.
func (p *Producer) close() {
	p.cl.Close()
	p.direct.Close()
}
