// Package service is the work of the program bidder: it puts the engine, the
// admission and the HTTP layer together, keeps the campaigns and stops them.
package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/config"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/obs"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/engine"
	"dsp-lab/services/bidder/internal/httpapi"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/metrics"
	"dsp-lab/services/bidder/internal/model"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/updates"
)

const (
	ppm        = 1_000_000
	pollerWait = 500 * time.Millisecond
)

// Work is the work of the bidder; now is the technical clock.
func Work(now func() time.Time) obs.Work {
	return func(ctx context.Context, app *obs.App) error { return run(ctx, app, now) }
}

// check refuses the settings the bidder cannot work with. Those of the engine
// are checked by engine.New.
func check(c *config.Config) error {
	b := c.Bidder
	switch {
	case b.HTTPAddr == "":
		return errors.New("bidder.http_addr is not set")
	case b.EventURL == "":
		return errors.New("bidder.event_url is not set: set DSP_BIDDER_EVENT_URL to the address of tracker")
	case c.Kafka.Brokers == "":
		return errors.New("kafka.brokers is not set: set DSP_KAFKA_BROKERS to the address of Kafka")
	case c.Files.Dir == "":
		return errors.New("files.dir is not set: set DSP_FILES_DIR to the folder of the file storage")
	case b.MaxImps < 1 || b.MaxInflightPerCPU < 1 || b.TmaxDefaultMS < 1:
		return errors.New("bidder.max_imps, max_inflight_per_cpu and tmax_default_ms: want 1 or more")
	case b.NetworkReserveMS < 0 || b.SafetyReserveMS < 0 || b.QueueLimitMS < 0:
		return errors.New("bidder.network_reserve_ms, safety_reserve_ms and queue_limit_ms: want 0 or more")
	case c.Snapshot.RebuildIntervalS < 1 || c.Snapshot.MaxAgeS < 1:
		return errors.New("snapshot.rebuild_interval_s and max_age_s: want 1 or more")
	case !(b.ExploreShare >= 0 && b.ExploreShare <= 1):
		return errors.New("bidder.explore_share: want from 0 to 1")
	}
	return nil
}

// measures is what the metrics of the bidder are made of.
type measures struct {
	reg        prometheus.Registerer
	exchanges  []string
	gate       *admission.Gate
	fresh      *admission.Freshness
	errs       *obs.Throttle
	partitions int
}

// measure makes the state of the updates and registers the metrics. The admin
// server answers by then, so every gauge can be read from the moment it is
// registered.
func (k *keeper) measure(m measures) *metrics.Metrics {
	k.state = updates.New(updates.Options{
		Now: k.now, Fresh: m.fresh, Kill: &m.gate.Kill, Errors: m.errs, Partitions: m.partitions,
	})
	counted := metrics.New(m.reg, m.exchanges, metrics.Gauges{
		Inflight:         func() float64 { return float64(m.gate.Inflight()) },
		SnapshotAge:      func() float64 { return m.fresh.Age(k.now()).Seconds() },
		SnapshotVersion:  func() float64 { return float64(k.version.Load()) },
		SnapshotRejected: func() float64 { return float64(k.skipped.Load()) },
		ModelVersion:     func() float64 { return float64(model.Stub{}.Version()) },
		Campaigns: func() float64 {
			known, _ := k.state.Counts()
			return float64(known)
		},
		CampaignsStopped: func() float64 {
			_, stopped := k.state.Counts()
			return float64(stopped)
		},
		KillSwitch: func() float64 {
			if m.gate.Kill.Load() {
				return 1
			}
			return 0
		},
	})
	k.state.Instrument(updates.Metrics{
		SkippedVersion: counted.SkippedVersion, SkippedSnapshot: counted.SkippedSnapshot,
		Unknown: counted.UpdatesUnknown, PauseSeconds: counted.ApplyPause,
	})
	k.rebuilt, k.applied = counted.Rebuild, counted.ApplyRebuild
	return counted
}

func millis(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func seconds(n int) time.Duration { return time.Duration(n) * time.Second }

func run(ctx context.Context, app *obs.App, now func() time.Time) error {
	cfg := app.Config
	b := cfg.Bidder
	if err := check(cfg); err != nil {
		return err
	}
	pause, grace, err := drainPlan(seconds(b.DrainS))
	if err != nil {
		return err
	}
	exchanges, err := cfg.LoadExchanges()
	if err != nil {
		return fmt.Errorf("load exchanges: %w", err)
	}
	keys, err := token.ParseKeys(cfg.Secrets.TokenKeys.Reveal())
	if err != nil {
		return fmt.Errorf("DSP_TOKEN_KEYS: %w", err)
	}
	builder, err := openrtb.NewBuilder(keys, b.EventURL, cfg.Budget.BidExpS)
	if err != nil {
		return err
	}
	clock, err := bizclock.New(now, bizclock.Settings{
		EpochMS: cfg.Lab.EpochMS, StartedMS: cfg.Lab.StartedMS, TimeScale: cfg.Lab.TimeScale,
	})
	if err != nil {
		return err
	}
	core, err := engine.New(engine.Options{
		Now: now, Clock: clock, Shares: lease.Stub{}, Model: model.Stub{}, Builder: builder,
		MinTime: millis(b.MinEngineMS), ProfileTimeout: millis(cfg.Profile.TimeoutMS),
		MaxCandidates: b.MaxCandidates, TopK: b.TopK, ShadingGrid: cfg.Model.ShadingGrid,
		GlobalMaxBidMicros: b.GlobalMaxBidMicros, ExplorePPM: uint32(b.ExploreShare * ppm),
	})
	if err != nil {
		return err
	}
	store, err := blob.NewDir(cfg.Files.Dir)
	if err != nil {
		return fmt.Errorf("files.dir: %w", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			app.Log.Warn("closing the file storage", "error", err.Error())
		}
	}()

	fresh := admission.NewFreshness(now(), seconds(cfg.Snapshot.MaxAgeS))
	// GOMAXPROCS is read once: the limit follows the start of the program.
	gate := admission.NewGate(fresh, b.MaxInflightPerCPU*runtime.GOMAXPROCS(0), millis(b.QueueLimitMS))
	k := &keeper{
		store: store, engine: core, now: now,
		every: seconds(cfg.Snapshot.RebuildIntervalS), log: app.Log, errs: app.Errors,
		newReader: func(offsets map[int32]int64, handle kafka.Handler) (topicReader, error) {
			return kafka.NewReader(kafka.ReaderConfig{
				Brokers: cfg.Kafka.Brokers, Topic: kafka.CampaignUpdates, Offsets: offsets,
				Handle: handle, Registerer: app.Metrics,
			})
		},
	}
	names := make([]string, len(exchanges))
	for i, e := range exchanges {
		names[i] = e.Name
	}
	counted := k.measure(measures{
		reg: app.Metrics, exchanges: names, gate: gate, fresh: fresh, errs: app.Errors,
		partitions: cfg.Kafka.Partitions.CampaignUpdates,
	})
	handler := httpapi.New(httpapi.Options{
		Now: now, Engine: core, Gate: gate, Metrics: counted, Errors: app.Errors,
		Exchanges: exchanges, MaxImps: b.MaxImps,
		TmaxDefault: millis(b.TmaxDefaultMS), NetworkReserve: millis(b.NetworkReserveMS),
		SafetyReserve: millis(b.SafetyReserveMS),
		Delay:         millis(b.DebugDelayMS), DelayShare: b.DebugDelayShare,
	})
	delay := time.Duration(0)
	if b.DebugDelayMS > 0 && b.DebugDelayShare > 0 {
		delay = millis(b.DebugDelayMS)
		app.Log.Warn("answers are delayed on purpose", "debug_delay_ms", b.DebugDelayMS, "debug_delay_share", b.DebugDelayShare)
	}
	k.warm = func(ctx context.Context, s *dspv1.Snapshot) {
		sent, bids := warmUp(ctx, handler, s, exchanges)
		app.Log.Info("warmed up", "requests", sent, "with_bids", bids)
	}
	k.ready = func() {
		app.SetReady(true)
		app.Log.Info("ready")
	}

	// The trace is always recorded: it is wanted after the spike that was not
	// expected. At 2000 requests a second on two processors its cost was not
	// told apart from the noise of the measurement, and its window of 5 s took
	// 1.2 MB of the 64 MB it may use.
	if err := app.EnableTrace(); err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.WithoutCancel(ctx), "tcp", b.HTTPAddr)
	if err != nil {
		return listenError(err)
	}
	app.Log.Info("listening", "http_addr", listener.Addr().String())

	// The campaigns are kept until the stop begins, or the server dies.
	pollCtx, stopPolling := context.WithCancel(ctx)
	defer stopPolling()
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		k.run(pollCtx)
	}()

	err = serve(ctx, app.Log, newServer(handler, app.Errors, delay), listener, handler.Drain, pause, grace)
	stopPolling()
	// A load that has begun ends on its own: it has pause and grace to do so.
	wait := time.NewTimer(pollerWait)
	defer wait.Stop()
	select {
	case <-polled:
	case <-wait.C:
		err = errors.Join(err, errors.New("the campaigns were still loading"))
	}
	return err
}

// listenError drops the address, which the error of the net package quotes: a
// secret may have been put there by mistake.
func listenError(err error) error {
	reason := errors.New("invalid address")
	for _, known := range []error{syscall.EADDRINUSE, syscall.EACCES, syscall.EADDRNOTAVAIL} {
		if errors.Is(err, known) {
			reason = known
		}
	}
	return fmt.Errorf("cannot listen on bidder.http_addr: %w", reason)
}
