package service

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/snapshot"
	"dsp-lab/services/bidder/internal/targeting"
)

// indexer takes a new snapshot; *engine.Engine is one.
type indexer interface {
	SetSnapshot(s *dspv1.Snapshot) map[targeting.Reason]int
}

// keeper keeps the engine on the current snapshot: it reads the pointer every
// interval and loads a new version. A snapshot that cannot be loaded leaves the
// previous one in work.
type keeper struct {
	store  blob.Store
	engine indexer
	fresh  *admission.Freshness
	now    func() time.Time
	every  time.Duration
	log    *slog.Logger
	errs   *obs.Throttle
	// warm runs the warm-up on the first snapshot, before requests see it.
	warm func(ctx context.Context, s *dspv1.Snapshot)
	// ready is called once: after the first snapshot, or when there is none yet
	// (docs/decisions/011, point 2). A broken one does not make ready.
	ready func()

	// version of the snapshot in work, 0 without one, and the campaigns of it
	// that the index left out.
	version, skipped atomic.Uint64
	isReady          bool
}

// run polls until ctx is canceled.
func (k *keeper) run(ctx context.Context) {
	ticker := time.NewTicker(k.every)
	defer ticker.Stop()
	for {
		k.poll(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (k *keeper) poll(ctx context.Context) {
	have := k.version.Load()
	version, err := snapshot.Current(ctx, k.store, snapshot.Limits{})
	read := k.now()
	switch {
	case ctx.Err() != nil:
		return
	case errors.Is(err, snapshot.ErrNone) && have == 0:
		k.becomeReady()
		return
	case err != nil:
		k.errs.Error("snapshot pointer cannot be read", "error", err.Error())
		return
	}
	if version != have {
		s, err := snapshot.Load(ctx, k.store, snapshot.Limits{})
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			k.errs.Error("snapshot cannot be loaded", "error", err.Error())
			// The pointer was read, so the one in work stays fresh.
			if have != 0 {
				k.fresh.Confirm(read)
			}
			return
		}
		skipped := k.engine.SetSnapshot(s)
		total := 0
		for _, n := range skipped {
			total += n
		}
		if have == 0 {
			k.warm(ctx, s)
			// The warm-up takes a while, and it is not staleness.
			read = k.now()
		}
		k.version.Store(s.GetVersion())
		k.skipped.Store(uint64(total))
		k.log.Info("snapshot loaded", "snapshot_version", s.GetVersion(), "campaigns", len(s.GetCampaigns()), "skipped", skipped)
	}
	k.fresh.Confirm(read)
	k.becomeReady()
}

func (k *keeper) becomeReady() {
	if !k.isReady {
		k.isReady = true
		k.ready()
	}
}
