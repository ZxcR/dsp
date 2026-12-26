// Package engine picks the campaigns and the prices of the bids for a parsed
// request: steps 3 to 10 of TZ 6.1. It knows nothing about HTTP, Kafka and the
// storages; shares of the budget, profiles and models are behind interfaces. It
// handles money and has no fractions: they stay in model and pricing.
package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/model"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/pricing"
	"dsp-lab/services/bidder/internal/profile"
	"dsp-lab/services/bidder/internal/targeting"
)

// Numbers of the TZ that have no key in the settings are constants: these, and
// the factor of exploration in price.go (0.7 to 1.3).
const (
	// With less time left than this the exact model is not asked: only the
	// light estimate (TZ 6.1, "Срок").
	lightOnlyBelow = 20 * time.Millisecond

	// Attempts to reserve the price for one impression (TZ 6.1, step 9).
	maxReserveAttempts = 3

	// A larger buffer is not returned to the pool (TZ 6.1, "Правила горячего
	// пути").
	maxPooledBytes = 64 << 10

	// flagExplore is bit 0 of the flags of the token.
	flagExplore = 1
)

// Reason of a request without bids: a value of the closed list of TZ 6.1.
type Reason = openrtb.Reason

// Reasons the engine gives, besides UnsupportedImp and NoSize of openrtb.
const (
	BlockedDomain  Reason = "blocked_domain"
	NoCandidates   Reason = "no_candidates"
	FilteredBudget Reason = "filtered_budget"
	FilteredPace   Reason = "filtered_pace"
	FilteredFreq   Reason = "filtered_freq"
	FilteredFloor  Reason = "filtered_floor"
	FilteredPolicy Reason = "filtered_policy"
	LowValue       Reason = "low_value"
	Deadline       Reason = "deadline"
	StaleSnapshot  Reason = "stale_snapshot" // no snapshot was set yet
)

// Request is what the HTTP layer gives the engine.
type Request struct {
	OpenRTB *openrtb.Request
	// Deadline is the technical time the answer is needed by.
	Deadline time.Time
}

// ProfileFetcher reads the profile of a user.
type ProfileFetcher = profile.Fetcher

// Responder writes the body of the response; *openrtb.Builder is one.
type Responder interface {
	Build(req *openrtb.Request, bids []openrtb.Bid) ([]byte, error)
}

// ProfileOutcome tells how the reading of the profile went.
type ProfileOutcome string

// Outcomes of the reading of a profile.
const (
	ProfileSkipped ProfileOutcome = "skipped" // no consent or nothing to bid on
	ProfileOK      ProfileOutcome = "ok"      // an empty one is ok too
	ProfileError   ProfileOutcome = "error"
	ProfileTimeout ProfileOutcome = "timeout"
)

// Bid is what the bid log needs to know about one bid. Token.UserID is zero.
type Bid struct {
	ImpID       string
	Token       token.Token
	Size        openrtb.Size
	FloorMicros int64
	PacePPM     uint32
	Quote       pricing.Quote // as computed, before exploration and the caps
	Estimate    model.Estimate
}

// Candidates counts campaigns after every step, summed over the impressions.
type Candidates struct {
	Index    int // accepted by the index
	Domains  int // left by the domain lists
	Filtered int // passed the filters
	Kept     int // of them left by max_candidates
	Top      int // taken for the exact model
	Priced   int // with a price
}

// Stages is the time spent in the steps, summed over the impressions.
type Stages struct {
	Profile, Index, Filter, Model, Price, Total time.Duration
}

// Result of one request. It belongs to the caller.
type Result struct {
	Body   []byte // of the response; nil without bids
	Reason Reason // empty with bids
	Bids   []Bid

	Profile         ProfileOutcome
	Candidates      Candidates
	Stages          Stages
	LeaseRejects    int // reservations refused
	LightOnly       bool
	SnapshotVersion uint64
	ModelVersion    uint32
}

// Options of an engine. All fields but Model are required.
type Options struct {
	Now     func() time.Time // technical time
	Clock   *bizclock.Clock  // business time
	Shares  lease.Shares
	Model   model.Model // nil: model.Stub
	Builder Responder

	MinTime            time.Duration // bidder.min_engine_ms: less left is no bid
	ProfileTimeout     time.Duration // profile.timeout_ms
	MaxCandidates      int           // bidder.max_candidates
	TopK               int           // bidder.top_k
	ShadingGrid        int           // model.shading_grid
	GlobalMaxBidMicros int64         // bidder.global_max_bid_micros
	ExplorePPM         uint32        // bidder.explore_share in millionths
}

// catalog is one snapshot, immutable.
type catalog struct {
	index   *targeting.Index
	zones   []*time.Location // by the number of the campaign
	stops   []*atomic.Bool   // by the number: set, the campaign gets no bid
	version uint64
}

// Engine is safe for concurrent use.
type Engine struct {
	o       Options
	catalog atomic.Pointer[catalog]
	pool    sync.Pool
}

// New checks the options.
func New(o Options) (*Engine, error) {
	switch {
	case o.Now == nil || o.Clock == nil || o.Shares == nil || o.Builder == nil:
		return nil, errors.New("engine: no clock, shares or builder")
	case o.MinTime < 0 || o.ProfileTimeout <= 0:
		return nil, errors.New("engine: minimal time is negative or profile timeout is not positive")
	case o.MaxCandidates < 1 || o.TopK < 1 || o.ShadingGrid < 2:
		return nil, errors.New("engine: max candidates and top k must be at least 1, the shading grid at least 2")
	case o.GlobalMaxBidMicros <= 0 || o.ExplorePPM > ppm:
		return nil, errors.New("engine: global max bid is not positive or explore share is above 1")
	}
	if o.Model == nil {
		o.Model = model.Stub{}
	}
	e := &Engine{o: o}
	e.pool.New = func() any { return new(scratch) }
	return e, nil
}

// SetSnapshot indexes the campaigns of s and swaps them in; see SetCampaigns.
func (e *Engine) SetSnapshot(s *dspv1.Snapshot) map[targeting.Reason]int {
	return e.SetCampaigns(s.GetVersion(), s.GetCampaigns(), nil)
}

// SetCampaigns indexes the campaigns and swaps them in. Requests in work keep
// the old ones. stop, which may be nil, gives the flag that stops a campaign at
// once, without a new index. It returns the campaigns left out, by reason. The
// engine keeps the campaigns, which must not change afterwards.
func (e *Engine) SetCampaigns(version uint64, campaigns []*dspv1.Campaign,
	stop func(id uint32) *atomic.Bool,
) map[targeting.Reason]int {
	index, skipped := targeting.Build(campaigns)
	c := &catalog{
		index: index, version: version,
		zones: make([]*time.Location, index.Len()), stops: make([]*atomic.Bool, index.Len()),
	}
	for n := range c.stops {
		if stop != nil {
			c.stops[n] = stop(index.Campaign(n).GetId())
		}
		if c.stops[n] == nil {
			c.stops[n] = new(atomic.Bool)
		}
	}
	zones := map[string]*time.Location{}
	for n := range c.zones {
		name := index.Campaign(n).GetTimezone()
		zone, ok := zones[name]
		if !ok {
			zone, _ = bizclock.LoadLocation(name) // the index took known ones only
			zones[name] = zone
		}
		c.zones[n] = zone
	}
	e.catalog.Store(c)
	return skipped
}

// candidate is a campaign that passed the filters.
type candidate struct {
	n, creative int32
	pacePPM     uint32 // of its share
}

type scored struct {
	candidate
	light    int64 // value by the light estimate, up to the cap
	estimate model.Estimate
}

type quoted struct {
	candidate
	quote    pricing.Quote
	estimate model.Estimate
}

// scratch is the memory of one request.
type scratch struct {
	set, work targeting.Set
	sizes     []targeting.Size
	supply    []bool
	passed    []candidate
	scored    []scored
	quoted    []quoted
	won       []int32 // campaigns that got an impression of this request
	bids      []openrtb.Bid
	input     model.Input
	profile   profile.Profile
}

// trim empties a buffer for reuse, or drops one that grew too large.
func trim[T any](s []T) []T {
	var zero T
	if uintptr(cap(s))*unsafe.Sizeof(zero) > maxPooledBytes {
		return nil
	}
	clear(s[:cap(s)])
	return s[:0]
}

// reset forgets the request: nothing of the user may outlive it.
func (s *scratch) reset() {
	s.set, s.work = trim(s.set), trim(s.work)
	s.sizes, s.supply = trim(s.sizes), trim(s.supply)
	s.passed, s.scored, s.quoted = trim(s.passed), trim(s.scored), trim(s.quoted)
	s.won, s.bids = trim(s.won), trim(s.bids)
	s.input = model.Input{}
	s.profile = profile.Profile{}
}

// request is the state of one call of Handle.
type request struct {
	*scratch
	in       *openrtb.Request
	deadline time.Time
	start    time.Time
	business time.Time // one reading for activity, budget day and frequency
	cat      *catalog
	known    bool // the profile was read
	res      *Result
}

// Handle decides on the bids of req and writes the response. No bid is not an
// error: the result then has a reason and no body. An error is a fault of the
// program. fetch is called at most once and never without consent.
func (e *Engine) Handle(ctx context.Context, req *Request, fetch ProfileFetcher) (*Result, error) {
	s := e.pool.Get().(*scratch)
	defer func() {
		s.reset()
		e.pool.Put(s)
	}()
	return e.handle(ctx, s, req, fetch)
}

func (e *Engine) handle(ctx context.Context, s *scratch, req *Request, fetch ProfileFetcher) (*Result, error) {
	start := e.o.Now()
	q := &request{
		scratch: s, in: req.OpenRTB, deadline: req.Deadline, start: start,
		business: e.o.Clock.At(start), cat: e.catalog.Load(),
		res: &Result{Profile: ProfileSkipped, ModelVersion: e.o.Model.Version()},
	}
	reason, err := e.run(ctx, q, fetch)
	q.res.Stages.Total = e.o.Now().Sub(start)
	if err != nil {
		return nil, err
	}
	if len(q.res.Bids) == 0 {
		q.res.Reason = reason
	}
	return q.res, nil
}

func expired(ctx context.Context, now, deadline time.Time) bool {
	return ctx.Err() != nil || !now.Before(deadline)
}

// run returns the reason to report if there are no bids.
func (e *Engine) run(ctx context.Context, q *request, fetch ProfileFetcher) (Reason, error) {
	if q.deadline.Sub(q.start) < e.o.MinTime || expired(ctx, q.start, q.deadline) {
		return Deadline, nil
	}
	if q.cat == nil {
		return StaleSnapshot, nil
	}
	q.res.SnapshotVersion = q.cat.version

	// The quick refusal, without the network (step 3).
	supply := false
	for i := range q.in.Imps {
		ok := q.cat.index.HasSupply(uint32(q.in.Exchange.Number), q.targetSizes(&q.in.Imps[i]))
		q.supply = append(q.supply, ok)
		supply = supply || ok
	}

	reason := NoCandidates
	if supply {
		if now := e.o.Now(); expired(ctx, now, q.deadline) {
			return Deadline, nil
		}
		e.readProfile(ctx, q, fetch)
		for i := range q.in.Imps {
			if !q.supply[i] {
				reason = NoCandidates
				continue
			}
			if reason = e.imp(ctx, q, &q.in.Imps[i]); reason == Deadline {
				q.res.Bids = nil
				return Deadline, nil
			}
		}
	}
	// The reason of the last impression of the request.
	if n := len(q.in.Skipped); q.in.LastSkipped && n > 0 {
		reason = q.in.Skipped[n-1].Reason
	}
	if len(q.bids) == 0 {
		return reason, nil
	}

	lap := e.o.Now()
	body, err := e.o.Builder.Build(q.in, q.bids)
	if err != nil {
		return "", fmt.Errorf("engine: response: %w", err)
	}
	now := e.o.Now()
	q.res.Stages.Price += now.Sub(lap)
	if expired(ctx, now, q.deadline) {
		// What is reserved stays open until the watermark returns it (TZ 6.3).
		q.res.Bids = nil
		return Deadline, nil
	}
	q.res.Body = body
	return "", nil
}

func (q *request) targetSizes(imp *openrtb.Imp) []targeting.Size {
	q.sizes = q.sizes[:0]
	for _, s := range imp.Sizes {
		q.sizes = append(q.sizes, targeting.Size(s))
	}
	return q.sizes
}

// readProfile makes the only network call of a request (step 4, I3).
func (e *Engine) readProfile(ctx context.Context, q *request, fetch ProfileFetcher) {
	if !q.in.Consent || fetch == nil {
		return
	}
	lap := e.o.Now()
	limit := min(e.o.ProfileTimeout, q.deadline.Sub(lap)/4)
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	p, err := fetch.Fetch(ctx, q.in.UserID)
	q.res.Stages.Profile = e.o.Now().Sub(lap)
	switch {
	case err == nil:
		q.res.Profile, q.profile, q.known = ProfileOK, p, true
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		q.res.Profile = ProfileTimeout
	default:
		q.res.Profile = ProfileError
	}
}
