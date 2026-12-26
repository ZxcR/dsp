package service

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/snapshot"
	"dsp-lab/services/bidder/internal/targeting"
	"dsp-lab/services/bidder/internal/updates"
)

// indexer takes a new set of campaigns; *engine.Engine is one.
type indexer interface {
	SetCampaigns(version uint64, campaigns []*dspv1.Campaign, stop func(id uint32) *atomic.Bool) map[targeting.Reason]int
}

// topicReader reads campaign.updates; *kafka.Reader is one.
type topicReader interface {
	Run(ctx context.Context) error
	CaughtUp() <-chan struct{}
}

// reading is one run of a reader.
type reading struct {
	stop     context.CancelFunc
	done     chan error
	caughtUp <-chan struct{} // nil once it has been acted on
	base     uint64          // the snapshot whose offsets it started from
}

// keeper keeps the engine on the campaigns of control, in one goroutine: it
// takes every new snapshot, keeps a reader of the topic on it and builds the
// index, at most once in every interval (TZ 6.2).
type keeper struct {
	store     blob.Store
	engine    indexer
	state     *updates.State
	newReader func(offsets map[int32]int64, handle kafka.Handler) (topicReader, error)
	now       func() time.Time
	every     time.Duration
	rebuilt   prometheus.Observer // the time of a build
	applied   prometheus.Observer // from the receipt of an edit to its index
	log       *slog.Logger
	errs      *obs.Throttle
	// warm runs the warm-up on the first index, before requests see it.
	warm func(ctx context.Context, s *dspv1.Snapshot)
	// ready is called once: when the first index is built and the topic read to
	// its end, or when there is no snapshot yet (docs/decisions/011, point 2).
	// A broken snapshot does not make ready.
	ready func()

	// version of the snapshot of the index in work, 0 without one, and the
	// campaigns that the index left out.
	version, skipped atomic.Uint64

	have     uint64 // the snapshot installed, 0: none
	rejected uint64 // the snapshot the topic no longer continues
	reading  *reading
	synced   bool // the topic of the reader has been read to its end
	warmed   bool
	isReady  bool
}

// run works until ctx is canceled and returns when the reader has stopped.
func (k *keeper) run(ctx context.Context) {
	defer k.stopReading()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		var caughtUp <-chan struct{}
		var failed <-chan error
		if k.reading != nil {
			caughtUp, failed = k.reading.caughtUp, k.reading.done
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			start := k.now()
			k.cycle(ctx)
			timer.Reset(k.every - k.now().Sub(start))
		case <-caughtUp:
			k.reading.caughtUp = nil
			k.sync(ctx)
			timer.Reset(k.every)
		case err := <-failed:
			if ctx.Err() != nil {
				k.reading.done <- err // for stopReading
				return
			}
			k.reset(err)
		}
	}
}

// cycle takes a new snapshot, if there is one, and builds what has changed.
func (k *keeper) cycle(ctx context.Context) {
	k.poll(ctx)
	if k.synced && ctx.Err() == nil {
		k.build()
	}
}

// readTimeout bounds one reading of the storage, so that a hung one does not
// stop the polling for good. A storage has to honour the context: a directory
// does so only between its calls.
const readTimeout = 30 * time.Second

func (k *keeper) current(ctx context.Context) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	return snapshot.Current(ctx, k.store, snapshot.Limits{})
}

func (k *keeper) load(ctx context.Context) (*dspv1.Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	return snapshot.Load(ctx, k.store, snapshot.Limits{})
}

func (k *keeper) poll(ctx context.Context) {
	version, err := k.current(ctx)
	switch {
	case ctx.Err() != nil:
		return
	case errors.Is(err, snapshot.ErrNone) && k.have == 0:
		k.becomeReady()
		return
	case err != nil:
		k.errs.Error("snapshot pointer cannot be read", "error", err.Error())
		return
	case version == k.rejected:
		k.errs.Error("waiting for a snapshot written after the reset of the topic", "snapshot_version", version)
		return
	case version == k.have && k.reading != nil:
		return
	}
	s, err := k.load(ctx)
	switch {
	case ctx.Err() != nil:
		return
	case err != nil:
		// The campaigns in work stay: the topic keeps them current.
		k.errs.Error("snapshot cannot be loaded", "error", err.Error())
		return
	}
	k.state.Install(s)
	k.have = s.GetVersion()
	k.log.Info("snapshot loaded", "snapshot_version", s.GetVersion(), "campaigns", len(s.GetCampaigns()))
	if k.reading == nil {
		k.startReading(ctx, s)
	}
}

func (k *keeper) startReading(ctx context.Context, s *dspv1.Snapshot) {
	offsets := map[int32]int64{}
	for _, o := range s.GetOffsets() {
		offsets[o.GetPartition()] = o.GetNextOffset()
	}
	reader, err := k.newReader(offsets, k.state.Handle)
	if err != nil {
		// Only the offsets of the snapshot can be wrong here.
		k.errs.Error("the topic cannot be read from the offsets of the snapshot", "error", err.Error())
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &reading{stop: cancel, done: make(chan error, 1), caughtUp: reader.CaughtUp(), base: s.GetVersion()}
	go func() { r.done <- reader.Run(ctx) }()
	k.reading = r
}

func (k *keeper) stopReading() {
	if k.reading == nil {
		return
	}
	k.reading.stop()
	if err := <-k.reading.done; !errors.Is(err, context.Canceled) {
		// It had failed just before the stop.
		k.errs.Error("campaign updates could not be read on", "error", err.Error())
	}
	k.reading = nil
}

// reset starts over after a reader that has ended: what it has told is thrown
// away, and a snapshot newer than the one it started from is waited for. The
// index in work stays until then, and its freshness runs out.
func (k *keeper) reset(err error) {
	k.errs.Error("campaign updates cannot be read on, waiting for a new snapshot", "error", err.Error())
	k.reading.stop()
	k.rejected, k.have, k.synced = k.reading.base, 0, false
	k.reading = nil
	k.state.Reset()
}

// sync makes the campaigns usable once the topic is read to its end.
func (k *keeper) sync(ctx context.Context) {
	campaigns := k.build()
	if !k.warmed {
		k.warm(ctx, &dspv1.Snapshot{Campaigns: campaigns})
		if ctx.Err() != nil {
			return
		}
		k.warmed = true
	}
	k.synced = true
	k.state.Open()
	k.log.Info("campaign updates read to the end", "snapshot_version", k.have)
	k.becomeReady()
}

// build puts what has changed into a new index and returns its campaigns.
func (k *keeper) build() []*dspv1.Campaign {
	start := k.now()
	b, ok := k.state.Build()
	if !ok {
		return nil
	}
	skipped := k.engine.SetCampaigns(b.Version, b.Campaigns, b.Stop)
	now := k.now()
	k.rebuilt.Observe(now.Sub(start).Seconds())
	for _, received := range b.Received {
		k.applied.Observe(now.Sub(received).Seconds())
	}
	total := b.Duplicates
	for _, n := range skipped {
		total += n
	}
	k.skipped.Store(uint64(total))
	if k.version.Swap(b.Version) != b.Version {
		k.log.Info("index built", "snapshot_version", b.Version, "campaigns", len(b.Campaigns), "skipped", skipped,
			"duplicates", b.Duplicates)
	}
	return b.Campaigns
}

func (k *keeper) becomeReady() {
	if !k.isReady {
		k.isReady = true
		k.ready()
	}
}
