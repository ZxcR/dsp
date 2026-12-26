package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	maxBatch      = 500
	commitTimeout = 5 * time.Second
	leaveTimeout  = 5 * time.Second
	lagInterval   = 5 * time.Second
	lagTimeout    = 5 * time.Second
)

// ErrPositionLost means that the saved position of the group is no longer in the
// log, usually because retention deleted it. Messages were lost; the consumer
// does not skip over them by itself. Someone has to reset the group offsets.
var ErrPositionLost = errors.New("kafka: saved consumer position is not in the log")

// Handler processes a batch. Messages of one partition are in order. Returning
// nil confirms the whole batch; an error confirms nothing. A batch can come
// again after an error or a crash, so processing must tolerate repeats.
// Run returns the error wrapped, so it must not carry message keys or bodies.
//
// The group does not rebalance while a batch is processed. A handler that takes
// longer than the rebalance timeout (one minute) costs the member its place,
// and Run then returns the commit error.
type Handler func(ctx context.Context, batch []Message) error

// ConsumerConfig describes a consumer of one topic. All fields are required.
type ConsumerConfig struct {
	Brokers    string
	Group      string
	Topic      string
	Handle     Handler
	Registerer prometheus.Registerer
	// Now is the technical clock of the lag in seconds.
	Now func() time.Time
}

// Consumer reads a topic as a member of a group and commits the position only
// after the handler succeeded. A group without a saved position reads from the
// start of the log.
type Consumer struct {
	cfg ConsumerConfig
	lag *lagTracker

	// Changed by tests only.
	maxBatch    int
	lagInterval time.Duration
	onAssigned  func([]int32)
	onRefresh   func()
	onCommitted func()
	opts        []kgo.Opt
}

// session is what the callbacks of one Run share.
type session struct {
	// Cleared when Run begins to stop: leaving the group revokes everything,
	// which must not count as losing the partitions.
	live atomic.Bool
	// Asks for a lag refresh without waiting for the ticker.
	assigned chan struct{}
}

func newSession() *session {
	s := &session{assigned: make(chan struct{}, 1)}
	s.live.Store(true)
	return s
}

// groupError watches for the group taking the partitions away from a member.
type groupError func(error)

func (f groupError) OnGroupManageError(err error) { f(err) }

// membershipGone tells the errors by which the group says that the partitions
// are not ours from a broker that is merely out of reach.
func membershipGone(err error) bool {
	return errors.Is(err, kerr.UnknownMemberID) || errors.Is(err, kerr.IllegalGeneration) ||
		errors.Is(err, kerr.FencedInstanceID)
}

// NewConsumer checks the config and registers the lag metrics.
func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if _, err := workingTopic(cfg.Topic); err != nil {
		return nil, err
	}
	return newConsumer(cfg)
}

func newConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if _, err := parseBrokers(cfg.Brokers); err != nil {
		return nil, err
	}
	if cfg.Group == "" || cfg.Handle == nil || cfg.Registerer == nil || cfg.Now == nil {
		return nil, errors.New("kafka: consumer needs Group, Handle, Registerer and Now")
	}
	lag, err := newLagTracker(cfg.Registerer, cfg.Topic, cfg.Now)
	if err != nil {
		return nil, err
	}
	return &Consumer{cfg: cfg, lag: lag, maxBatch: maxBatch, lagInterval: lagInterval}, nil
}

// Run consumes until ctx is done or something fails, and returns the reason:
// ctx.Err(), the error of the handler, a read error or a commit error. Every
// call starts a new group member from the saved position, so calling Run again
// after an error repeats the failed batch. Calls must not overlap.
//
// A stop by ctx removes the lag series. After an error they stay, with their
// state, so that a consumer that keeps failing still shows its growing lag.
//
// Once ctx is done and Handle has returned, Run returns within 11 seconds even
// if Kafka hangs: a commit that was started gets the rest of its 5 seconds,
// leaving the group 5 more and closing the client 1.
func (c *Consumer) Run(ctx context.Context) (err error) {
	s := newSession()
	c.lag.newSession()
	cl, err := c.newClient(s)
	if err != nil {
		return err
	}
	adm := kadm.NewClient(cl)
	lagCtx, stopLag := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { c.watchLag(lagCtx, adm, s.assigned) })
	defer func() {
		s.live.Store(false)
		stopLag()
		wg.Wait()
		stopped := ctx.Err() != nil && errors.Is(err, ctx.Err())
		if ctx.Err() == nil {
			// The last word of this member: it may never live until a tick. A
			// stop does not wait for it, also one that comes meanwhile.
			c.refreshLag(ctx, adm)
		}
		shutdown(cl)
		if stopped {
			c.lag.forgetAll()
		}
	}()
	return c.consume(ctx, cl)
}

// newClient makes a group member. A partition leaves the metrics when it is
// revoked from a live member, when the group says the member lost it, or when
// the first assignment of the next Run does not have it. OnPartitionsLost is
// not used: it also fires when the broker is out of reach.
func (c *Consumer) newClient(s *session) (*kgo.Client, error) {
	opts := []kgo.Opt{
		kgo.ConsumerGroup(c.cfg.Group),
		kgo.ConsumeTopics(c.cfg.Topic),
		kgo.DisableAutoCommit(),
		// A rebalance waits until the polled batch is processed and committed,
		// so a commit never touches a partition that already moved away.
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		// A position outside the log is an error, not a silent jump.
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, added map[string][]int32) {
			if s.live.Load() {
				c.lag.assign(added[c.cfg.Topic])
				select {
				case s.assigned <- struct{}{}:
				default:
				}
			}
			if c.onAssigned != nil {
				c.onAssigned(added[c.cfg.Topic])
			}
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			if s.live.Load() {
				c.lag.forget(revoked[c.cfg.Topic])
			}
		}),
		kgo.WithHooks(groupError(func(err error) {
			if s.live.Load() && membershipGone(err) {
				c.lag.forgetAll()
			}
		})),
	}
	return newClient(c.cfg.Brokers, append(opts, c.opts...)...)
}

func (c *Consumer) consume(ctx context.Context, cl *kgo.Client) error {
	for {
		fetches := cl.PollRecords(ctx, c.maxBatch)
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, e := range fetches.Errors() {
			if errors.Is(e.Err, kerr.OffsetOutOfRange) {
				return fmt.Errorf("kafka: consume %s partition %d: %w: %w", c.cfg.Topic, e.Partition, ErrPositionLost, e.Err)
			}
			return fmt.Errorf("kafka: consume %s partition %d: %w", c.cfg.Topic, e.Partition, e.Err)
		}
		records := fetches.Records()
		if len(records) == 0 {
			cl.AllowRebalance()
			continue
		}

		batch := make([]Message, len(records))
		for i, r := range records {
			batch[i] = Message{Key: r.Key, Value: r.Value, Time: r.Timestamp, Partition: r.Partition, Offset: r.Offset}
		}
		c.lag.polled(batch)
		if err := c.cfg.Handle(ctx, batch); err != nil {
			return fmt.Errorf("kafka: handle %s: %w", c.cfg.Topic, err)
		}
		if err := commit(ctx, cl, records); err != nil {
			return fmt.Errorf("kafka: commit %s: %w", c.cfg.Topic, err)
		}
		c.lag.committed(batch)
		if c.onCommitted != nil {
			c.onCommitted()
		}
		cl.AllowRebalance()
	}
}

// commit has its own deadline: a processed batch is saved even if ctx was
// canceled while it was processed.
func commit(ctx context.Context, cl *kgo.Client, records []*kgo.Record) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	return cl.CommitRecords(ctx, records...)
}

// shutdown leaves the group and closes within leaveTimeout.
func shutdown(cl *kgo.Client) {
	cl.AllowRebalance()
	ctx, cancel := context.WithTimeout(context.Background(), leaveTimeout)
	defer cancel()
	// A failed leave only delays the rebalance until the session expires.
	_ = cl.LeaveGroupContext(ctx)
	cl.Close()
}
