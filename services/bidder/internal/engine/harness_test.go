package engine

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/model"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/profile"
)

// start is a Wednesday, 12:00 UTC.
var start = time.Date(2030, 1, 2, 12, 0, 0, 0, time.UTC)

// fakeClock is the technical time of a test; it moves only when told.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type reservation struct {
	key   lease.Key
	price int64
	at    time.Time
}

type want struct {
	key    lease.Key
	maxBid int64
}

// shares gives every campaign what "left" says, or no limit.
type shares struct {
	mu       sync.Mutex
	left     map[uint32]int64  // by campaign
	none     map[uint32]bool   // no live share
	pace     map[uint32]uint32 // lease.FullPace by default
	refuse   map[uint32]bool   // State promises, Reserve refuses
	wanted   []want
	asked    []lease.Key
	reserved []reservation
	tries    int
	// after runs at the end of Reserve.
	after func()
}

func newShares() *shares {
	return &shares{left: map[uint32]int64{}, none: map[uint32]bool{}, pace: map[uint32]uint32{}, refuse: map[uint32]bool{}}
}

func (s *shares) State(k lease.Key, _ time.Time) (lease.State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, k)
	if s.none[k.CampaignID] {
		return lease.State{}, false
	}
	state := lease.State{AvailableMicros: 1 << 62, PacePPM: lease.FullPace}
	if left, ok := s.left[k.CampaignID]; ok {
		state.AvailableMicros = left
	}
	if pace, ok := s.pace[k.CampaignID]; ok {
		state.PacePPM = pace
	}
	return state, true
}

func (s *shares) Want(k lease.Key, maxBid int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wanted = append(s.wanted, want{k, maxBid})
}

func (s *shares) Reserve(k lease.Key, price int64, at time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.after != nil {
		defer s.after() // only moves the clock of the test
	}
	s.tries++
	if s.refuse[k.CampaignID] {
		return false
	}
	if left, ok := s.left[k.CampaignID]; ok {
		if price > left {
			return false
		}
		s.left[k.CampaignID] = left - price
	}
	s.reserved = append(s.reserved, reservation{k, price, at})
	return true
}

// counting counts the responses built.
type counting struct {
	Responder
	mu    sync.Mutex
	calls int
	bids  []openrtb.Bid
	after func()
}

func (c *counting) Build(r *openrtb.Request, bids []openrtb.Bid) ([]byte, error) {
	c.mu.Lock()
	c.calls++
	c.bids = append(c.bids[:0], bids...)
	c.mu.Unlock()
	if c.after != nil {
		c.after()
	}
	return c.Responder.Build(r, bids)
}

type fetchFunc func(context.Context, token.UserID) (profile.Profile, error)

func (f fetchFunc) Fetch(ctx context.Context, u token.UserID) (profile.Profile, error) {
	return f(ctx, u)
}

// fetcher counts the calls and gives one answer.
type fetcher struct {
	mu    sync.Mutex
	calls int
	p     profile.Profile
	err   error
}

func (f *fetcher) Fetch(context.Context, token.UserID) (profile.Profile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.p, f.err
}

// fakeModel answers with fixed numbers, or with what the functions say.
type fakeModel struct {
	light, exact func(*model.Input) model.Estimate
	noExact      bool
	win          *model.Win
}

func (fakeModel) Version() uint32 { return 7 }

func (m fakeModel) Light(in *model.Input) model.Estimate {
	if m.light == nil {
		return model.Stub{}.Light(in)
	}
	return m.light(in)
}

func (m fakeModel) Exact(in *model.Input) (model.Estimate, bool) {
	if m.noExact {
		return model.Estimate{PCTR: 1, PCVR: 1}, false // must be ignored
	}
	if m.exact == nil {
		return m.Light(in), true
	}
	return m.exact(in), true
}

func (m fakeModel) Win(exchange uint16, size openrtb.Size) model.Win {
	if m.win != nil {
		return *m.win
	}
	return model.Stub{}.Win(exchange, size)
}

var keys = func() *token.Keyring {
	k, err := token.ParseKeys("1:" + strings.Repeat("ab", 32))
	if err != nil {
		panic(err)
	}
	return k
}()

func builder(t testing.TB) *openrtb.Builder {
	b, err := openrtb.NewBuilder(keys, "http://t.example", 60)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type harness struct {
	t       testing.TB
	clock   *fakeClock
	shares  *shares
	builder *counting
	fetch   *fetcher
	options Options
	engine  *Engine
}

// newHarness makes an engine over the campaigns; change may alter the options.
func newHarness(t testing.TB, campaigns []*dspv1.Campaign, change ...func(*Options)) *harness {
	t.Helper()
	h := &harness{
		t: t, clock: &fakeClock{t: start}, shares: newShares(), fetch: &fetcher{},
		builder: &counting{Responder: builder(t)},
	}
	business, err := bizclock.New(h.clock.Now, bizclock.Settings{})
	if err != nil {
		t.Fatal(err)
	}
	h.options = Options{
		Now: h.clock.Now, Clock: business, Shares: h.shares, Builder: h.builder,
		MinTime: 5 * time.Millisecond, ProfileTimeout: 10 * time.Millisecond,
		MaxCandidates: 1000, TopK: 30, ShadingGrid: 24, GlobalMaxBidMicros: 5_000_000,
	}
	for _, f := range change {
		f(&h.options)
	}
	h.engine, err = New(h.options)
	if err != nil {
		t.Fatal(err)
	}
	if campaigns != nil {
		if skipped := h.engine.SetSnapshot(&dspv1.Snapshot{Version: 9, Campaigns: campaigns}); len(skipped) != 0 {
			t.Fatal("campaigns left out of the index:", skipped)
		}
	}
	return h
}

// campaign is worth 100 000 micro-units a show, may pay 200 000 and fits the
// request of newRequest.
func campaign(id uint32, change ...func(*dspv1.Campaign)) *dspv1.Campaign {
	c := &dspv1.Campaign{
		Id: id, AdvertiserId: 100 + id%7, Active: true, Timezone: "UTC", PacingAsap: true,
		Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: 100_000_000, MaxBidMicros: 200_000,
		Targeting: &dspv1.Targeting{},
		Creatives: []*dspv1.Creative{{Id: id*10 + 1, Width: 300, Height: 250, Adomain: "shop.example", ImageUrl: "http://c.example/1.png"}},
	}
	for _, f := range change {
		f(c)
	}
	return c
}

func imp(id string, floor int64) openrtb.Imp {
	return openrtb.Imp{ID: id, Sizes: []openrtb.Size{{W: 300, H: 250}}, FloorMicros: floor}
}

// newRequest is a second price request with consent: the price is the value.
func newRequest(change ...func(*openrtb.Request)) *openrtb.Request {
	r := &openrtb.Request{
		ID:          "req",
		Exchange:    openrtb.Exchange{Number: 1, Currency: "RUB", DefaultAuctionType: openrtb.SecondPrice, SendsBurl: true},
		AuctionType: openrtb.SecondPrice,
		Imps:        []openrtb.Imp{imp("1", 0)},
		Domain:      "news.example",
		UserID:      token.UserID{1, 2, 3},
		Consent:     true,
	}
	for _, f := range change {
		f(r)
	}
	return r
}

func (h *harness) handle(r *openrtb.Request, within ...time.Duration) *Result {
	h.t.Helper()
	d := 45 * time.Millisecond
	if len(within) > 0 {
		d = within[0]
	}
	res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: r, Deadline: h.clock.Now().Add(d)}, h.fetch)
	if err != nil {
		h.t.Fatal(err)
	}
	switch {
	case (res.Reason == "") != (len(res.Bids) > 0), (res.Body == nil) != (len(res.Bids) == 0):
		h.t.Fatalf("result disagrees with itself: reason %q, %d bids, %d bytes", res.Reason, len(res.Bids), len(res.Body))
	}
	return res
}

type response struct {
	SeatBid []struct {
		Bid []struct {
			ID, ImpID, CID, CrID, NURL string
			Price                      json.Number
		}
	}
}

// opened returns the tokens of the response by impression.
func opened(t testing.TB, res *Result) map[string]token.Token {
	t.Helper()
	var r response
	if err := json.Unmarshal(res.Body, &r); err != nil {
		t.Fatal(err)
	}
	out := map[string]token.Token{}
	for _, seat := range r.SeatBid {
		for _, b := range seat.Bid {
			_, sealed, _ := strings.Cut(b.NURL, "&t=")
			tok, err := keys.Open(sealed)
			if err != nil {
				t.Fatal(err)
			}
			out[b.ImpID] = tok
		}
	}
	return out
}
