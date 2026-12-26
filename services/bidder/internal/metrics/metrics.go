// Package metrics is what the bidder counts (TZ 6.1). Every series is made at
// start, so that a request looks up no label, and a label takes only values of
// closed lists: a name that came with a request never reaches it.
package metrics

import (
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/engine"
	"dsp-lab/services/bidder/internal/openrtb"
)

// BadRequest is the reason of a request answered with status 400.
const BadRequest openrtb.Reason = "bad_request"

// Reasons is the closed list of TZ 6.1.
var Reasons = []openrtb.Reason{
	BadRequest, admission.ExchangeOff, openrtb.UnsupportedImp, openrtb.NoSize, engine.BlockedDomain,
	engine.NoCandidates, engine.FilteredBudget, engine.FilteredPace, engine.FilteredFreq,
	engine.FilteredFloor, engine.FilteredPolicy, engine.LowValue, engine.Deadline, admission.Shed,
	admission.StaleSnapshot, admission.KillSwitch,
}

// UnknownExchange is the label of the requests to a name that no exchange has.
// The names of exchanges cannot start with "_".
const UnknownExchange = "_unknown"

var (
	stages   = []string{"queue", "parse", "profile", "index", "filter", "model", "price", "total"}
	steps    = []string{"index", "domains", "filtered", "kept", "top", "priced"}
	outcomes = []engine.ProfileOutcome{
		engine.ProfileSkipped, engine.ProfileOK, engine.ProfileError, engine.ProfileTimeout,
	}
)

// updateBuckets cover a pause, in microseconds, and an edit that waits for a
// build of the index.
var updateBuckets = []float64{0.00001, 0.0001, 0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 7.5, 10, 20, 60}

// The places of the steps of bidder_candidates.
const (
	stepIndex = iota
	stepDomains
	stepFiltered
	stepKept
	stepTop
	stepPriced
)

// Exchange is the counters of the requests of one exchange. Every request is
// counted in Requests and then either in Bids, when it is answered with bids, or
// under one reason: bids are counted in requests, not one by one.
type Exchange struct {
	Requests, Bids prometheus.Counter
	nobid          map[openrtb.Reason]prometheus.Counter
}

// NoBid counts a request without bids. A reason outside the closed list would be
// a mistake of the program: it is counted as no_candidates.
func (e *Exchange) NoBid(reason openrtb.Reason) {
	c, ok := e.nobid[reason]
	if !ok {
		c = e.nobid[engine.NoCandidates]
	}
	c.Inc()
}

// Metrics of the bidder.
type Metrics struct {
	Panics, EngineErrors, QueueUnknown, LeaseRejects prometheus.Counter

	// Of the updates of the campaigns: messages passed by, by why, and those
	// that cannot be understood; the time of a build of the index; the time
	// from the receipt of a change to its effect, of a stop and of an edit.
	SkippedVersion, SkippedSnapshot, UpdatesUnknown prometheus.Counter
	Rebuild, ApplyPause, ApplyRebuild               prometheus.Observer

	// Histograms of bidder_engine_seconds: from the arrival of the data to the
	// handler, the reading and parsing of the body, the steps of the engine and
	// the whole time inside the bidder up to the answer.
	Queue, Parse, Total                prometheus.Observer
	profile, index, filter, mdl, price prometheus.Observer

	candidates []prometheus.Observer // by steps
	profiles   map[engine.ProfileOutcome]prometheus.Counter
	exchanges  map[string]*Exchange
}

// Gauges are read when the metrics are collected.
type Gauges struct {
	Inflight                       func() float64
	SnapshotAge, SnapshotVersion   func() float64
	ModelVersion, SnapshotRejected func() float64
	Campaigns, CampaignsStopped    func() float64
	KillSwitch                     func() float64
}

// New registers the metrics of the exchanges of these names.
func New(reg prometheus.Registerer, exchanges []string, gauges Gauges) *Metrics {
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		reg.MustRegister(c)
		return c
	}
	vec := func(name, help string, labels ...string) *prometheus.CounterVec {
		c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
		reg.MustRegister(c)
		return c
	}
	gauge := func(name, help string, value func() float64) {
		if value == nil {
			value = func() float64 { return 0 }
		}
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, value))
	}

	m := &Metrics{
		Panics:       counter("bidder_panics_total", "Requests that panicked."),
		EngineErrors: counter("bidder_engine_errors_total", "Requests that the engine failed on: faults of the program."),
		QueueUnknown: counter("bidder_queue_wait_unknown_total", "Requests whose wait in the queue could not be told; taken as 0."),
		LeaseRejects: counter("bidder_lease_rejects_total", "Reservations in a share of the budget that were refused."),
		profiles:     map[engine.ProfileOutcome]prometheus.Counter{},
		exchanges:    map[string]*Exchange{},
	}

	requests := vec("bidder_requests_total", "Bid requests.", "exchange")
	bids := vec("bidder_bids_total", "Bid requests answered with bids.", "exchange")
	nobid := vec("bidder_nobid_total", "Bid requests answered without bids.", "exchange", "reason")
	for _, name := range append(slices.Clone(exchanges), UnknownExchange) {
		e := &Exchange{
			Requests: requests.WithLabelValues(name), Bids: bids.WithLabelValues(name),
			nobid: map[openrtb.Reason]prometheus.Counter{},
		}
		for _, r := range Reasons {
			e.nobid[r] = nobid.WithLabelValues(name, string(r))
		}
		m.exchanges[name] = e
	}

	seconds := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "bidder_engine_seconds", Help: "Time of the stages of a request.", Buckets: obs.LatencyBuckets,
	}, []string{"stage"})
	reg.MustRegister(seconds)
	stage := make([]prometheus.Observer, len(stages))
	for i, name := range stages {
		stage[i] = seconds.WithLabelValues(name)
	}
	m.Queue, m.Parse, m.profile, m.index = stage[0], stage[1], stage[2], stage[3]
	m.filter, m.mdl, m.price, m.Total = stage[4], stage[5], stage[6], stage[7]

	counts := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "bidder_candidates", Help: "Campaigns left after a step, summed over the impressions of a request.",
		Buckets: []float64{0, 1, 3, 10, 30, 100, 300, 1000, 3000, 10_000, 30_000, 100_000},
	}, []string{"step"})
	reg.MustRegister(counts)
	for _, step := range steps {
		m.candidates = append(m.candidates, counts.WithLabelValues(step))
	}

	profiles := vec("bidder_profile_total", "Readings of a profile by outcome.", "result")
	for _, o := range outcomes {
		m.profiles[o] = profiles.WithLabelValues(string(o))
	}

	gauge("bidder_inflight", "Admitted requests in work.", gauges.Inflight)
	gauge("bidder_snapshot_age_seconds", "Age of the oldest of the last heartbeats of control by partition, or time since the start without them.", gauges.SnapshotAge)
	gauge("bidder_snapshot_version", "Version of the snapshot in use, 0 without one.", gauges.SnapshotVersion)
	gauge("bidder_snapshot_skipped_campaigns", "Campaigns of the snapshot in use that could not be indexed.", gauges.SnapshotRejected)
	gauge("bidder_model_version", "Version of the model, 0 without one.", gauges.ModelVersion)
	gauge("bidder_campaigns", "Campaigns that the bidder knows.", gauges.Campaigns)
	gauge("bidder_campaigns_stopped", "Of the known campaigns, those that are stopped.", gauges.CampaignsStopped)
	gauge("bidder_kill_switch", "1 while the kill switch of control stops all bids.", gauges.KillSwitch)

	skipped := vec("bidder_updates_skipped_total",
		"Messages about campaigns and the kill switch passed by: not newer than the known version, or already in the snapshot.", "why")
	m.SkippedVersion, m.SkippedSnapshot = skipped.WithLabelValues("version"), skipped.WithLabelValues("snapshot")
	m.UpdatesUnknown = counter("bidder_updates_unknown_total", "Messages of campaign.updates that cannot be understood.")
	histogram := func(name, help string, labels ...string) *prometheus.HistogramVec {
		h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: updateBuckets}, labels)
		reg.MustRegister(h)
		return h
	}
	m.Rebuild = histogram("bidder_rebuild_seconds", "Time of a build of the index.").WithLabelValues()
	apply := histogram("bidder_update_apply_seconds", "Time from the receipt of a change of a campaign to its effect.", "kind")
	m.ApplyPause, m.ApplyRebuild = apply.WithLabelValues("pause"), apply.WithLabelValues("rebuild")
	return m
}

// Exchange returns the counters of an exchange, those of UnknownExchange for a
// name that New was not given.
func (m *Metrics) Exchange(name string) *Exchange {
	if e, ok := m.exchanges[name]; ok {
		return e
	}
	return m.exchanges[UnknownExchange]
}

// Result records what the engine did for one request.
func (m *Metrics) Result(r *engine.Result) {
	// Only the steps that ran are observed: a zero for one that did not would
	// pull the quantiles down. A step that ran took some time.
	ran := func(o prometheus.Observer, d time.Duration) bool {
		if d > 0 {
			o.Observe(d.Seconds())
		}
		return d > 0
	}
	if c, ok := m.profiles[r.Profile]; ok {
		c.Inc()
	}
	if r.Profile != engine.ProfileSkipped {
		m.profile.Observe(r.Stages.Profile.Seconds())
	}
	c := r.Candidates
	count := func(step, n int) { m.candidates[step].Observe(float64(n)) }
	if ran(m.index, r.Stages.Index) {
		count(stepIndex, c.Index)
		count(stepDomains, c.Domains)
	}
	if ran(m.filter, r.Stages.Filter) {
		count(stepFiltered, c.Filtered)
		count(stepKept, c.Kept)
	}
	// The light estimate and the choice of top_k follow the filters when
	// something passed them.
	if c.Kept > 0 {
		count(stepTop, c.Top)
	}
	ran(m.mdl, r.Stages.Model)
	if ran(m.price, r.Stages.Price) {
		count(stepPriced, c.Priced)
	}
	if r.LeaseRejects > 0 {
		m.LeaseRejects.Add(float64(r.LeaseRejects))
	}
}
