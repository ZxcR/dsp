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
	// The deadline of the requests of one step. A broker that does not answer in
	// time counts as unreachable, and its connection is closed.
	requestTimeout = 5 * time.Second
	// How long a broker holds a fetch when there is nothing new.
	fetchWait = 500 * time.Millisecond
	// Above the largest batch of a topic, so that a partition always advances.
	partitionMaxBytes = 2 << 20
	// How often the gauges of the lag in seconds are brought up to date.
	readerLagInterval = time.Second
)

// ErrLogReset means that a position of the reader is not in the log any more:
// the topic was recreated or lost its end. What was read from it before cannot
// be continued; the caller starts again from a newer state, such as a snapshot.
var ErrLogReset = errors.New("kafka: the position is not in the log, the topic was reset")

var errNotConnected = errors.New("kafka: nothing has been read from Kafka yet")

// The timestamps by which ListOffsets is asked for the ends of a partition.
const (
	logEnd   = -1
	logStart = -2
)

// ReaderConfig describes a reader of a whole compacted topic.
type ReaderConfig struct {
	Brokers string
	Topic   string
	// Offsets is the next offset to read in each partition. A partition that is
	// not listed is read from its start. May be nil.
	Offsets map[int32]int64
	// Handle gets the messages of one partition at a time, in order, and is never
	// called twice at once. An error ends Run.
	Handle     Handler
	Registerer prometheus.Registerer
}

// Reader reads all partitions of a topic without a consumer group and commits
// nothing: its user keeps the topic in memory and reads it again after a
// restart. It is for one call of Run.
//
// It publishes the lag of each partition under the names of the lag of a
// Consumer. The end of a partition is learned from the answers to the reads, so
// the lag in messages is that of the last answer: while Handle runs or Kafka is
// silent it is the lag in seconds that grows. Until a partition has answered,
// its messages are 0 and its seconds are counted from its first appearance.
// The series exist only while Run reads: nothing updates them afterwards, and
// that nothing is read shows in kafka_reader_up.
//
// Every partition is followed by a goroutine with a client of its own, so that
// one that has no leader, or whose leader hangs, does not delay the others.
type Reader struct {
	cfg          ReaderConfig
	up           *prometheus.GaugeVec
	failures     *prometheus.CounterVec
	lag          *lagTracker
	lagInterval  time.Duration // changed by tests only
	caughtUp     chan struct{}
	started      atomic.Bool
	decompressor kgo.Decompressor
	// Sends a request made for a partition, or for none (-1), to a broker, or to
	// any of them (-1). Changed by tests only.
	send func(ctx context.Context, cl *kgo.Client, partition, broker int32, req kmsg.Request) (kmsg.Response, error)

	// Held around Handle.
	handling sync.Mutex

	mu      sync.Mutex
	id      [16]byte        // of the topic, set before the partitions are followed
	states  map[int32]error // why a partition does not answer, nil if it does
	behind  map[int32]bool  // partitions that have not reached their first end
	connect error           // the state while the partitions are not known yet
	fatal   error           // what ends Run
	cancel  context.CancelFunc
}

// cursor is the place of one partition, owned by its goroutine.
type cursor struct {
	cl        *kgo.Client
	partition int32
	leader    int32 // -1: to be found
	placed    bool  // position and end are known
	position  int64 // the next offset to read
	end       int64 // where the partition ended when it was first reached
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
	lag, err := newLagTracker(cfg.Registerer, cfg.Topic, time.Now)
	if err != nil {
		return nil, err
	}
	return &Reader{
		cfg: cfg, up: up, failures: failures, lag: lag, lagInterval: readerLagInterval, caughtUp: make(chan struct{}),
		connect: errNotConnected, decompressor: kgo.DefaultDecompressor(), send: sendRequest,
	}, nil
}

func sendRequest(ctx context.Context, cl *kgo.Client, _, broker int32, req kmsg.Request) (kmsg.Response, error) {
	if broker < 0 {
		return cl.Request(ctx, req)
	}
	return cl.Broker(int(broker)).Request(ctx, req)
}

// CaughtUp is closed once Handle has succeeded, in every partition, on what was
// there when Run first reached that partition. It stays open if Run ends before
// that.
func (r *Reader) CaughtUp() <-chan struct{} { return r.caughtUp }

// Err is nil while every partition is answered by Kafka, and otherwise the
// reason why one of them is not. The reader keeps retrying by itself. Safe for
// concurrent use.
func (r *Reader) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.errLocked()
}

func (r *Reader) errLocked() error {
	switch {
	case r.fatal != nil:
		return r.fatal
	case r.states == nil:
		return r.connect
	}
	for _, p := range slices.Sorted(maps.Keys(r.states)) {
		if r.states[p] != nil {
			return r.states[p]
		}
	}
	return nil
}

func (r *Reader) publishLocked() {
	up := 1.0
	if r.errLocked() != nil {
		up = 0
	}
	r.up.WithLabelValues(r.cfg.Topic).Set(up)
}

func (r *Reader) setState(partition int32, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.states[partition] = err
	r.publishLocked()
}

// stop ends Run because of fatal, unless it is ending already.
func (r *Reader) stop(ctx context.Context, fatal error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Err() == nil {
		r.fatal = fatal
		r.publishLocked()
	}
	r.cancel()
}

// Run reads until ctx is done and returns ctx.Err(). Before that it returns
// only on ErrLogReset or on an error of Handle. However it ends, the lag series
// are removed before it returns; kafka_reader_up stays at 0 unless it was ctx
// that ended it. Failures of Kafka, at the start or later, are retried without losing the place; Err shows them. As the
// partitions are read independently, messages of one can be handled before
// another turns out to need ErrLogReset.
func (r *Reader) Run(ctx context.Context) error {
	if !r.started.CompareAndSwap(false, true) {
		return errors.New("kafka: a Reader runs once")
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	r.mu.Lock()
	r.cancel = cancel
	r.publishLocked()
	r.mu.Unlock()

	// The partitions whose offsets are given are known before Kafka tells.
	r.expect(slices.Collect(maps.Keys(r.cfg.Offsets)))
	var watch sync.WaitGroup
	watch.Go(func() { r.watchLag(run) })

	err := r.follow(run)
	cancel()
	watch.Wait()
	// Nobody updates them from here on, and a frozen one may well say 0.
	r.lag.forgetAll()
	if ctx.Err() != nil {
		r.up.DeleteLabelValues(r.cfg.Topic)
		return ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fatal != nil {
		return r.fatal
	}
	return err
}

// expect shows partitions from which nothing has been learned yet: their lag in
// seconds grows until they answer.
func (r *Reader) expect(partitions []int32) {
	r.lag.assign(partitions)
	r.lag.publish(time.Now(), partitions, nil)
}

// watchLag runs beside the reading, so that a hung Handle or a silent Kafka
// shows as a growing lag.
func (r *Reader) watchLag(ctx context.Context) {
	ticker := time.NewTicker(r.lagInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.lag.publish(time.Now(), nil, nil)
		}
	}
}

// learned publishes the lag of a partition that reads next at position and ends
// at end, both told by an answer received just now.
func (r *Reader) learned(partition int32, position, end int64) {
	r.lag.publish(time.Now(), []int32{partition},
		map[int32]offsets{partition: {lag: max(end-position, 0), position: position}})
}

// follow finds the partitions and reads each of them until ctx is done.
func (r *Reader) follow(ctx context.Context) error {
	partitions, err := r.discover(ctx)
	if err != nil || ctx.Err() != nil {
		return err
	}
	cursors := make([]*cursor, 0, len(partitions))
	defer func() {
		for _, c := range cursors {
			c.cl.Close()
		}
	}()
	for _, p := range partitions {
		cl, err := r.client()
		if err != nil {
			return err
		}
		cursors = append(cursors, &cursor{cl: cl, partition: p, leader: -1})
	}
	var wg sync.WaitGroup
	for _, c := range cursors {
		wg.Go(func() { r.read(ctx, c) })
	}
	wg.Wait()
	return nil
}

func (r *Reader) client() (*kgo.Client, error) {
	return newClient(r.cfg.Brokers)
}

// discover waits for Kafka to tell which partitions the topic has. Those
// without a leader are told too.
func (r *Reader) discover(ctx context.Context) ([]int32, error) {
	cl, err := r.client()
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	for {
		rctx, cancel := context.WithTimeout(ctx, requestTimeout)
		topic, err := r.metadata(rctx, cl, -1)
		cancel()
		if ctx.Err() != nil {
			return nil, nil
		}
		if err == nil {
			return r.begin(ctx, topic), nil
		}
		r.failures.WithLabelValues(r.cfg.Topic).Inc()
		r.mu.Lock()
		r.connect = err
		r.publishLocked()
		r.mu.Unlock()
		backoff(ctx)
	}
}

// begin takes over what is known of the topic once it is first described.
func (r *Reader) begin(ctx context.Context, topic kmsg.MetadataResponseTopic) []int32 {
	states, behind := map[int32]error{}, map[int32]bool{}
	for _, p := range topic.Partitions {
		states[p.Partition], behind[p.Partition] = errNotConnected, true
	}
	for p, offset := range r.cfg.Offsets {
		if !behind[p] {
			r.stop(ctx, fmt.Errorf("kafka: read %s: no partition %d to read from offset %d: %w",
				r.cfg.Topic, p, offset, ErrLogReset))
			return nil
		}
	}
	partitions := slices.Sorted(maps.Keys(states))
	r.expect(partitions)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.id, r.states, r.behind = topic.TopicID, states, behind
	return partitions
}

func backoff(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(retryPause):
	}
}

// read follows one partition until ctx is done.
func (r *Reader) read(ctx context.Context, c *cursor) {
	for ctx.Err() == nil {
		err := r.step(ctx, c)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			r.failures.WithLabelValues(r.cfg.Topic).Inc()
			r.setState(c.partition, err)
			// What was learned before is not the whole lag any more.
			r.lag.publish(time.Now(), []int32{c.partition}, nil)
			c.leader = -1 // it may have moved
			backoff(ctx)
		}
	}
}

// step finds the leader if needed and fetches once. An error is retried; what
// cannot be retried ends the reader through stop.
func (r *Reader) step(ctx context.Context, c *cursor) error {
	if c.leader < 0 {
		if err := r.locate(ctx, c); err != nil || c.leader < 0 {
			return err
		}
	}
	return r.fetch(ctx, c)
}

// metadata describes the topic. A topic without partitions is an error.
func (r *Reader) metadata(ctx context.Context, cl *kgo.Client, partition int32) (kmsg.MetadataResponseTopic, error) {
	var none kmsg.MetadataResponseTopic
	req := kmsg.NewPtrMetadataRequest()
	t := kmsg.NewMetadataRequestTopic()
	t.Topic = kmsg.StringPtr(r.cfg.Topic)
	req.Topics = append(req.Topics, t)
	req.AllowAutoTopicCreation = false
	resp, err := r.send(ctx, cl, partition, -1, req)
	if err == nil {
		topics := resp.(*kmsg.MetadataResponse).Topics
		switch {
		case len(topics) != 1:
			err = errors.New("the topic is not described")
		case topics[0].ErrorCode != 0:
			err = kerr.ErrorForCode(topics[0].ErrorCode)
		case len(topics[0].Partitions) == 0:
			err = errors.New("no partitions")
		default:
			return topics[0], nil
		}
	}
	return none, fmt.Errorf("kafka: read %s: metadata: %w", r.cfg.Topic, err)
}

// locate finds the leader of a partition and, the first time, where to start
// and where the partition ends now.
func (r *Reader) locate(ctx context.Context, c *cursor) error {
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	topic, err := r.metadata(rctx, c.cl, c.partition)
	if err != nil {
		return err
	}
	if topic.TopicID != r.id {
		r.stop(ctx, fmt.Errorf("kafka: read %s: the topic was recreated: %w", r.cfg.Topic, ErrLogReset))
		return nil
	}
	leader := int32(-1)
	for _, p := range topic.Partitions {
		if p.Partition == c.partition {
			leader = p.Leader
		}
	}
	if leader < 0 {
		return fmt.Errorf("kafka: read %s: partition %d has no leader", r.cfg.Topic, c.partition)
	}
	if c.placed {
		c.leader = leader
		return nil
	}

	start, err := r.listOffset(rctx, c, leader, logStart)
	if err != nil {
		return err
	}
	end, err := r.listOffset(rctx, c, leader, logEnd)
	if err != nil {
		return err
	}
	position := start
	if offset, ok := r.cfg.Offsets[c.partition]; ok {
		if offset > end {
			r.stop(ctx, fmt.Errorf("kafka: read %s: partition %d from offset %d: %w",
				r.cfg.Topic, c.partition, offset, ErrLogReset))
			return nil
		}
		// Before the start only compaction or deleted records: not a loss.
		position = max(offset, start)
	}
	c.leader, c.position, c.end, c.placed = leader, position, end, true
	return nil
}

// listOffset asks the leader for the start or the end of one partition, so that
// the state of the others does not matter.
func (r *Reader) listOffset(ctx context.Context, c *cursor, leader int32, which int64) (int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.TimeoutMillis = int32(requestTimeout.Milliseconds())
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = r.cfg.Topic
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Partition, p.Timestamp = c.partition, which
	t.Partitions = append(t.Partitions, p)
	req.Topics = append(req.Topics, t)
	resp, err := r.send(ctx, c.cl, c.partition, leader, req)
	if err == nil {
		topics := resp.(*kmsg.ListOffsetsResponse).Topics
		if len(topics) != 1 || len(topics[0].Partitions) != 1 {
			err = errors.New("no answer for the partition")
		} else if err = kerr.ErrorForCode(topics[0].Partitions[0].ErrorCode); err == nil {
			return topics[0].Partitions[0].Offset, nil
		}
	}
	return 0, fmt.Errorf("kafka: read %s partition %d: list offsets: %w", r.cfg.Topic, c.partition, err)
}

// fetch reads once from a partition. The request is built here, and not by the
// consumer of franz-go, because only this way the next offset is known when it
// moves past records that are not returned: control records at the end of the
// log and holes left by compaction.
func (r *Reader) fetch(ctx context.Context, c *cursor) error {
	topic := r.cfg.Topic
	req := kmsg.NewPtrFetchRequest()
	req.MaxWaitMillis = int32(fetchWait.Milliseconds())
	req.MinBytes = 1
	req.MaxBytes = partitionMaxBytes
	t := kmsg.NewFetchRequestTopic()
	t.Topic, t.TopicID = topic, r.id
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.Partition, rp.FetchOffset, rp.PartitionMaxBytes = c.partition, c.position, partitionMaxBytes
	t.Partitions = append(t.Partitions, rp)
	req.Topics = append(req.Topics, t)

	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	kresp, err := r.send(rctx, c.cl, c.partition, c.leader, req)
	if err == nil {
		err = kerr.ErrorForCode(kresp.(*kmsg.FetchResponse).ErrorCode)
	}
	if err != nil {
		return fmt.Errorf("kafka: read %s partition %d: fetch: %w", topic, c.partition, err)
	}
	topics := kresp.(*kmsg.FetchResponse).Topics
	if len(topics) != 1 || len(topics[0].Partitions) != 1 {
		return fmt.Errorf("kafka: read %s partition %d: no answer for the partition", topic, c.partition)
	}

	answer := &topics[0].Partitions[0]
	got, next := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{
		Offset: c.position, Topic: topic, Partition: c.partition,
	}, answer, r.decompressor, nil)
	switch {
	case errors.Is(got.Err, kerr.OffsetOutOfRange):
		return r.outOfRange(ctx, c)
	case got.Err != nil:
		return fmt.Errorf("kafka: read %s partition %d: %w", topic, c.partition, got.Err)
	case next == c.position && len(answer.RecordBatches) > 0:
		return fmt.Errorf("kafka: read %s partition %d: the broker sent nothing whole at offset %d",
			topic, c.partition, c.position)
	}
	// Before Handle: a slow one does not mean that Kafka does not answer.
	r.setState(c.partition, nil)
	if len(got.Records) > 0 {
		batch := messagesOf(got.Records)
		// Before Handle: what it takes, or waits for, is lag.
		r.lag.polled(batch)
		r.learned(c.partition, c.position, answer.HighWatermark)
		if !r.handle(ctx, batch) {
			return nil
		}
		r.lag.committed(batch)
	}
	c.position = next
	// Past control records and holes of compaction too.
	r.learned(c.partition, next, answer.HighWatermark)
	r.reached(c)
	return nil
}

func messagesOf(records []*kgo.Record) []Message {
	batch := make([]Message, len(records))
	for i, rec := range records {
		batch[i] = Message{Key: rec.Key, Value: rec.Value, Time: rec.Timestamp, Partition: rec.Partition, Offset: rec.Offset}
	}
	return batch
}

// handle passes the batch to Handle and reports whether it is done with.
func (r *Reader) handle(ctx context.Context, batch []Message) bool {
	r.handling.Lock()
	defer r.handling.Unlock()
	if ctx.Err() != nil { // stopped while another partition was handled
		return false
	}
	if err := r.cfg.Handle(ctx, batch); err != nil {
		// Under the lock, so that nothing is handled after the failed batch.
		r.stop(ctx, fmt.Errorf("kafka: handle %s: %w", r.cfg.Topic, err))
		return false
	}
	return true
}

// outOfRange decides what a position outside the log means.
func (r *Reader) outOfRange(ctx context.Context, c *cursor) error {
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	start, err := r.listOffset(rctx, c, c.leader, logStart)
	if err != nil {
		return err
	}
	end, err := r.listOffset(rctx, c, c.leader, logEnd)
	if err != nil {
		return err
	}
	switch {
	case c.position > end:
		r.stop(ctx, fmt.Errorf("kafka: read %s partition %d from offset %d: %w",
			r.cfg.Topic, c.partition, c.position, ErrLogReset))
		return nil
	case c.position < start:
		c.position = start
		r.reached(c)
		return nil
	}
	return fmt.Errorf("kafka: read %s partition %d: offset %d refused", r.cfg.Topic, c.partition, c.position)
}

// reached closes CaughtUp once every partition has got to its first end.
func (r *Reader) reached(c *cursor) {
	if c.position < c.end {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.behind[c.partition] {
		delete(r.behind, c.partition)
		if len(r.behind) == 0 {
			close(r.caughtUp)
		}
	}
}

// endOffsets lists the ends of all partitions of the topic, or returns an error.
func endOffsets(ctx context.Context, adm *kadm.Client, topic string) (map[int32]int64, error) {
	listed, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("kafka: list end offsets of %s: %w", topic, err)
	}
	out := map[int32]int64{}
	for p, o := range listed[topic] {
		if o.Err != nil {
			return nil, fmt.Errorf("kafka: list end offsets of %s: partition %d: %w", topic, p, o.Err)
		}
		out[p] = o.Offset
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("kafka: list end offsets of %s: no partitions", topic)
	}
	return out, nil
}
