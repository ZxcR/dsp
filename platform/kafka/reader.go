package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	// The pause after a failed exchange with Kafka.
	retryPause = 500 * time.Millisecond
	// The deadline of one round of requests to one broker. A broker that does
	// not answer in time counts as unreachable, and its connection is closed.
	requestTimeout = 5 * time.Second
	// How long a broker holds a fetch when there is nothing new, shared between
	// the leaders: they are asked one after another.
	fetchWait = 500 * time.Millisecond
	// Above the largest batch of a topic, so that a partition always advances.
	partitionMaxBytes = 2 << 20
	fetchMaxBytes     = 32 << 20
)

// ErrLogReset means that a position of the reader is not in the log any more:
// the topic was recreated or lost its end. What was read from it before cannot
// be continued; the caller starts again from a newer state, such as a snapshot.
var ErrLogReset = errors.New("kafka: the position is not in the log, the topic was reset")

var errNotConnected = errors.New("kafka: nothing has been read from Kafka yet")

// ReaderConfig describes a reader of a whole compacted topic.
type ReaderConfig struct {
	Brokers string
	Topic   string
	// Offsets is the next offset to read in each partition. A partition that is
	// not listed is read from its start. May be nil.
	Offsets map[int32]int64
	// Handle gets the messages of one partition at a time, in order. An error
	// ends Run.
	Handle     Handler
	Registerer prometheus.Registerer
}

// Reader reads all partitions of a topic without a consumer group and commits
// nothing: its user keeps the topic in memory and reads it again after a
// restart. It is for one call of Run.
type Reader struct {
	cfg      ReaderConfig
	up       *prometheus.GaugeVec
	failures *prometheus.CounterVec
	caughtUp chan struct{}
	started  atomic.Bool

	mu  sync.Mutex
	err error

	// Owned by Run.
	id           kadm.TopicID
	positions    map[int32]int64 // the next offset to read
	ends         map[int32]int64 // the ends found at the start
	leaders      map[int32][]int32
	decompressor kgo.Decompressor
}

// NewReader checks the config and registers the metrics. It does not connect.
// Only compacted topics can be read this way: in a topic with retention by time
// an offset before the start of the log means lost messages.
func NewReader(cfg ReaderConfig) (*Reader, error) {
	t, err := workingTopic(cfg.Topic)
	if err != nil {
		return nil, err
	}
	if !t.Compacted {
		return nil, fmt.Errorf("kafka: topic %q is not compacted, it cannot be read without a group", t.Name)
	}
	return newReader(cfg)
}

func newReader(cfg ReaderConfig) (*Reader, error) {
	if _, err := parseBrokers(cfg.Brokers); err != nil {
		return nil, err
	}
	if cfg.Handle == nil || cfg.Registerer == nil {
		return nil, errors.New("kafka: reader needs Handle and Registerer")
	}
	for p, o := range cfg.Offsets {
		if p < 0 || o < 0 {
			return nil, fmt.Errorf("kafka: reader: partition %d, offset %d: negative", p, o)
		}
	}
	cfg.Offsets = maps.Clone(cfg.Offsets)
	up, err := register(cfg.Registerer, prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_reader_up",
		Help: "1 while the reader of the whole topic gets answers from Kafka, otherwise 0.",
	}, []string{"topic"}))
	if err != nil {
		return nil, err
	}
	failures, err := register(cfg.Registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_reader_errors_total",
		Help: "Failed attempts of the reader to read from Kafka.",
	}, []string{"topic"}))
	if err != nil {
		return nil, err
	}
	return &Reader{
		cfg: cfg, up: up, failures: failures, caughtUp: make(chan struct{}),
		err: errNotConnected, decompressor: kgo.DefaultDecompressor(),
	}, nil
}

// CaughtUp is closed once Handle has succeeded on everything that was in the
// topic when Run first reached Kafka. It stays open if Run ends before that.
func (r *Reader) CaughtUp() <-chan struct{} { return r.caughtUp }

// Err is nil while Kafka answers, and otherwise the reason why it does not.
// The reader keeps retrying by itself. Safe for concurrent use.
func (r *Reader) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *Reader) setErr(err error) {
	r.mu.Lock()
	r.err = err
	r.mu.Unlock()
	up := 1.0
	if err != nil {
		up = 0
	}
	r.up.WithLabelValues(r.cfg.Topic).Set(up)
}

// Run reads until ctx is done and returns ctx.Err(). Before that it returns
// only on ErrLogReset or on an error of Handle. Failures of Kafka, at the start
// or later, are retried without losing the place; Err shows them.
func (r *Reader) Run(ctx context.Context) error {
	if !r.started.CompareAndSwap(false, true) {
		return errors.New("kafka: a Reader runs once")
	}
	// Short, so that a leader that moved is found soon.
	cl, err := newClient(r.cfg.Brokers, kgo.MetadataMinAge(metadataAge))
	if err != nil {
		return err
	}
	defer cl.Close()
	r.setErr(errNotConnected)
	adm := kadm.NewClient(cl)
	for {
		fatal, retry := r.round(ctx, cl, adm)
		if ctx.Err() != nil {
			r.up.DeleteLabelValues(r.cfg.Topic)
			return ctx.Err()
		}
		if fatal != nil {
			r.setErr(fatal)
			return fatal
		}
		if retry == nil {
			r.setErr(nil)
			continue
		}
		r.failures.WithLabelValues(r.cfg.Topic).Inc()
		r.setErr(retry)
		r.leaders = nil // they may have moved
		select {
		case <-ctx.Done():
		case <-time.After(retryPause):
		}
	}
}

// round asks every leader once. fatal ends Run, retry is tried again.
func (r *Reader) round(ctx context.Context, cl *kgo.Client, adm *kadm.Client) (fatal, retry error) {
	if r.leaders == nil {
		if fatal, retry = r.locate(ctx, adm); fatal != nil || retry != nil {
			return fatal, retry
		}
		r.markCaughtUp()
	}
	wait := fetchWait / time.Duration(len(r.leaders))
	for _, leader := range slices.Sorted(maps.Keys(r.leaders)) {
		fatal, err := r.fetch(ctx, cl, adm, leader, wait)
		if fatal != nil || ctx.Err() != nil {
			return fatal, nil
		}
		if err != nil {
			retry = err // the other leaders are still asked
		}
	}
	return nil, retry
}

// locate finds the leaders and, the first time, where to start and where the
// topic ends now.
func (r *Reader) locate(ctx context.Context, adm *kadm.Client) (fatal, retry error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	topic := r.cfg.Topic
	meta, err := adm.Metadata(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("kafka: read %s: metadata: %w", topic, err)
	}
	detail := meta.Topics[topic]
	if detail.Err != nil {
		return nil, fmt.Errorf("kafka: read %s: metadata: %w", topic, detail.Err)
	}
	if len(detail.Partitions) == 0 {
		return nil, fmt.Errorf("kafka: read %s: no partitions", topic)
	}
	if r.positions != nil && detail.ID != r.id {
		return fmt.Errorf("kafka: read %s: the topic was recreated: %w", topic, ErrLogReset), nil
	}

	if r.positions == nil {
		starts, err := startOffsets(ctx, adm, topic)
		if err != nil {
			return nil, err
		}
		ends, err := endOffsets(ctx, adm, topic)
		if err != nil {
			return nil, err
		}
		positions := maps.Clone(starts)
		for p, offset := range r.cfg.Offsets {
			if end, ok := ends[p]; !ok || offset > end {
				return fmt.Errorf("kafka: read %s: partition %d from offset %d: %w", topic, p, offset, ErrLogReset), nil
			}
			// Before the start only compaction or deleted records: not a loss.
			positions[p] = max(offset, starts[p])
		}
		r.id, r.positions, r.ends = detail.ID, positions, ends
	}

	leaders := map[int32][]int32{}
	for p := range r.positions {
		d, ok := detail.Partitions[p]
		if !ok || d.Leader < 0 {
			return nil, fmt.Errorf("kafka: read %s: partition %d has no leader", topic, p)
		}
		leaders[d.Leader] = append(leaders[d.Leader], p)
	}
	r.leaders = leaders
	return nil, nil
}

// fetch reads once from the partitions of a leader. The request is built here,
// and not by the consumer of franz-go, because only this way the next offset is
// known when it moves past records that are not returned: control records at
// the end of the log and holes left by compaction.
func (r *Reader) fetch(ctx context.Context, cl *kgo.Client, adm *kadm.Client, leader int32, wait time.Duration) (fatal, retry error) {
	topic := r.cfg.Topic
	req := kmsg.NewPtrFetchRequest()
	req.MaxWaitMillis = int32(wait.Milliseconds())
	req.MinBytes = 1
	req.MaxBytes = fetchMaxBytes
	t := kmsg.NewFetchRequestTopic()
	t.Topic, t.TopicID = topic, r.id
	for _, p := range r.leaders[leader] {
		rp := kmsg.NewFetchRequestTopicPartition()
		rp.Partition, rp.FetchOffset, rp.PartitionMaxBytes = p, r.positions[p], partitionMaxBytes
		t.Partitions = append(t.Partitions, rp)
	}
	req.Topics = append(req.Topics, t)

	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	kresp, err := cl.Broker(int(leader)).Request(rctx, req)
	if err == nil {
		err = kerr.ErrorForCode(kresp.(*kmsg.FetchResponse).ErrorCode)
	}
	if err != nil {
		return nil, fmt.Errorf("kafka: read %s: fetch: %w", topic, err)
	}

	for _, rt := range kresp.(*kmsg.FetchResponse).Topics {
		for i := range rt.Partitions {
			rp := &rt.Partitions[i]
			position, ok := r.positions[rp.Partition]
			if !ok {
				continue
			}
			got, next := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{
				Offset: position, Topic: topic, Partition: rp.Partition,
			}, rp, r.decompressor, nil)
			switch {
			case errors.Is(got.Err, kerr.OffsetOutOfRange):
				fatal, err := r.outOfRange(ctx, adm, rp.Partition)
				if fatal != nil {
					return fatal, nil
				}
				if err != nil {
					retry = err
				}
				continue
			case got.Err != nil:
				retry = fmt.Errorf("kafka: read %s partition %d: %w", topic, rp.Partition, got.Err)
				continue
			case next == position && len(rp.RecordBatches) > 0:
				retry = fmt.Errorf("kafka: read %s partition %d: the broker sent nothing whole at offset %d",
					topic, rp.Partition, position)
				continue
			}
			if len(got.Records) > 0 {
				batch := make([]Message, len(got.Records))
				for i, rec := range got.Records {
					batch[i] = Message{Key: rec.Key, Value: rec.Value, Time: rec.Timestamp, Partition: rec.Partition, Offset: rec.Offset}
				}
				if err := r.cfg.Handle(ctx, batch); err != nil {
					return fmt.Errorf("kafka: handle %s: %w", topic, err), nil
				}
			}
			r.positions[rp.Partition] = next
			r.markCaughtUp()
		}
	}
	return nil, retry
}

// outOfRange decides what a position outside the log means.
func (r *Reader) outOfRange(ctx context.Context, adm *kadm.Client, partition int32) (fatal, retry error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	topic, position := r.cfg.Topic, r.positions[partition]
	starts, err := startOffsets(ctx, adm, topic)
	if err != nil {
		return nil, err
	}
	ends, err := endOffsets(ctx, adm, topic)
	if err != nil {
		return nil, err
	}
	switch {
	case position > ends[partition]:
		return fmt.Errorf("kafka: read %s partition %d from offset %d: %w", topic, partition, position, ErrLogReset), nil
	case position < starts[partition]:
		r.positions[partition] = starts[partition]
		r.markCaughtUp()
		return nil, nil
	}
	return nil, fmt.Errorf("kafka: read %s partition %d: offset %d refused", topic, partition, position)
}

func (r *Reader) markCaughtUp() {
	select {
	case <-r.caughtUp:
		return
	default:
	}
	for p, end := range r.ends {
		if r.positions[p] < end {
			return
		}
	}
	r.setErr(nil) // whoever waits for CaughtUp sees a working reader
	close(r.caughtUp)
}

func startOffsets(ctx context.Context, adm *kadm.Client, topic string) (map[int32]int64, error) {
	listed, err := adm.ListStartOffsets(ctx, topic)
	return partitionOffsets("start", topic, listed, err)
}

func endOffsets(ctx context.Context, adm *kadm.Client, topic string) (map[int32]int64, error) {
	listed, err := adm.ListEndOffsets(ctx, topic)
	return partitionOffsets("end", topic, listed, err)
}

// partitionOffsets turns a listing into offsets of all partitions, or an error.
func partitionOffsets(which, topic string, listed kadm.ListedOffsets, err error) (map[int32]int64, error) {
	if err != nil {
		return nil, fmt.Errorf("kafka: list %s offsets of %s: %w", which, topic, err)
	}
	out := map[int32]int64{}
	for p, o := range listed[topic] {
		if o.Err != nil {
			return nil, fmt.Errorf("kafka: list %s offsets of %s: partition %d: %w", which, topic, p, o.Err)
		}
		out[p] = o.Offset
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("kafka: list %s offsets of %s: no partitions", which, topic)
	}
	return out, nil
}
