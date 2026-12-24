package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/model"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/profile"
)

type campaigns = []*dspv1.Campaign

func TestBid(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1)})
	res := h.handle(newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("imp-7", 500)} }))
	if len(res.Bids) != 1 || res.SnapshotVersion != 9 || res.LeaseRejects != 0 {
		t.Fatalf("%+v", res)
	}
	tok := opened(t, res)["imp-7"]
	want := token.Token{
		BidID: res.Bids[0].Token.BidID, BidMS: uint64(start.UnixMilli()), BudgetDay: 20300102, ExchangeID: 1,
		AdvertiserID: 101, CampaignID: 1, CreativeID: 11, BidPriceMicros: 100_000, UserID: token.UserID{1, 2, 3},
	}
	if tok != want {
		t.Errorf("token %+v, want %+v", tok, want)
	}
	if b := res.Bids[0]; b.ImpID != "imp-7" || b.FloorMicros != 500 || b.Token.UserID != (token.UserID{}) ||
		b.Quote.ValueMicros != 100_000 || b.PacePPM != 1_000_000 {
		t.Errorf("bid for the log %+v", b)
	}
	if res.Candidates != (Candidates{Index: 1, Domains: 1, Filtered: 1, Kept: 1, Top: 1, Priced: 1}) {
		t.Errorf("candidates %+v", res.Candidates)
	}
}

func TestStagesAreTimed(t *testing.T) {
	var h *harness
	h = newHarness(t, campaigns{campaign(1)}, func(o *Options) {
		o.Model = fakeModel{exact: func(*model.Input) model.Estimate { h.clock.Add(3 * time.Millisecond); return model.Estimate{} }}
	})
	h.builder.after = func() { h.clock.Add(2 * time.Millisecond) }
	fetch := fetchFunc(func(context.Context, token.UserID) (profile.Profile, error) {
		h.clock.Add(time.Millisecond)
		return profile.Profile{}, nil
	})
	res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: newRequest(), Deadline: start.Add(time.Second)}, fetch)
	if err != nil {
		t.Fatal(err)
	}
	want := Stages{Profile: time.Millisecond, Model: 3 * time.Millisecond, Price: 2 * time.Millisecond, Total: 6 * time.Millisecond}
	if res.Stages != want || res.ModelVersion != 7 {
		t.Errorf("stages %+v, want %+v", res.Stages, want)
	}
}

func TestPriceStaysWithinItsBounds(t *testing.T) {
	odd := []float64{0, 1, 0.5, 0.005, -1, 2, math.NaN(), math.Inf(1), math.Inf(-1), math.SmallestNonzeroFloat64}
	r := rand.New(rand.NewPCG(9, 10))
	amount := func() int64 {
		switch r.IntN(8) {
		case 0:
			return 1
		case 1:
			return math.MaxInt64 - r.Int64N(2)
		case 2:
			return 9_223_372_036_855 + r.Int64N(1000) // times ppm leaves int64
		}
		return 1 + r.Int64N(1_000_000)
	}
	bids := 0
	for i := range 3000 {
		e := model.Estimate{PCTR: odd[r.IntN(len(odd))], PCVR: odd[r.IntN(len(odd))]}
		win := model.Stub{}.Win(1, openrtb.Size{})
		if i%3 == 0 {
			win = model.Win{Alpha: odd[r.IntN(len(odd))] * 100, Beta: odd[r.IntN(len(odd))] * 3}
		}
		maxBid, global, floor, left, goalPrice := amount(), amount(), amount()-1, amount(), amount()
		if i%2 == 0 {
			maxBid, global, left = 1<<62, 1<<62, math.MaxInt64
			floor, goalPrice = r.Int64N(1<<40), 1<<62-r.Int64N(1<<60)
		}
		goal := dspv1.Goal(1 + r.IntN(3))
		h := newHarness(t, campaigns{campaign(1, func(c *dspv1.Campaign) {
			c.Goal, c.GoalPriceMicros, c.MaxBidMicros = goal, goalPrice, maxBid
		})}, func(o *Options) {
			o.GlobalMaxBidMicros, o.ExplorePPM = global, ppm // every bid explores
			o.Model = fakeModel{light: func(*model.Input) model.Estimate { return e }, win: &win}
		})
		h.shares.left[1] = left
		res := h.handle(newRequest(func(q *openrtb.Request) {
			q.AuctionType = uint8(1 + r.IntN(2))
			q.Imps = []openrtb.Imp{imp("1", floor)}
		}))
		for _, b := range res.Bids {
			bids++
			p := b.Token.BidPriceMicros
			if p > maxBid || p > global || p > left || p < floor || p <= 0 {
				t.Fatalf("case %d: price %d, max_bid %d, global %d, available %d, floor %d", i, p, maxBid, global, left, floor)
			}
			if b.Token.Flags != flagExplore {
				t.Fatalf("case %d: an explored bid without the flag", i)
			}
		}
	}
	if bids < 500 {
		t.Fatalf("only %d bids: the test checks too little", bids)
	}
}

func TestExploration(t *testing.T) {
	for _, share := range []uint32{0, ppm / 4, ppm} {
		h := newHarness(t, campaigns{campaign(1)}, func(o *Options) { o.ExplorePPM = share })
		explored, lowest, highest := 0, int64(math.MaxInt64), int64(0)
		const n = 4000
		for range n {
			b := h.handle(newRequest()).Bids[0]
			if b.Token.Flags == flagExplore {
				explored++
				lowest, highest = min(lowest, b.Token.BidPriceMicros), max(highest, b.Token.BidPriceMicros)
			} else if b.Token.BidPriceMicros != 100_000 {
				t.Fatalf("price %d without exploration", b.Token.BidPriceMicros)
			}
		}
		if got := explored * ppm / n; got < int(share)-30_000 || got > int(share)+30_000 {
			t.Errorf("share %d: explored %d of %d", share, explored, n)
		}
		if share == ppm && (lowest < 70_000 || lowest > 71_000 || highest > 130_000 || highest < 129_000) {
			t.Errorf("factors %d..%d, want 70000..130000", lowest, highest)
		}
	}
}

func TestExplorationKeepsTheFloor(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1)}, func(o *Options) { o.ExplorePPM = ppm })
	for range 300 {
		res := h.handle(newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("1", 99_000)} }))
		if p := res.Bids[0].Token.BidPriceMicros; p < 99_000 {
			t.Fatalf("price %d below the floor", p)
		}
	}
}

// Every reason the engine can give, and the order of the filters: a campaign
// that fails several is counted at the first, several campaigns at the furthest.
func TestReasons(t *testing.T) {
	inactive := func(x *dspv1.Campaign) { x.Active = false }
	noShare, paceZero := uint32(2), uint32(3) // campaigns the shares treat apart
	dear := func(x *dspv1.Campaign) { x.MaxBidMicros = 100 }
	banned := func(x *dspv1.Campaign) { x.Creatives[0].Adomain = "Bad.Example" }
	capped := func(x *dspv1.Campaign) { x.FreqCount, x.FreqHours = 1, 24 }
	poor := func(x *dspv1.Campaign) { x.GoalPriceMicros = 500_000 } // worth 500
	denied := func(x *dspv1.Campaign) { x.Targeting.DomainsDeny = []string{"news.example"} }
	elsewhere := func(x *dspv1.Campaign) { x.Targeting.Regions = []string{"R1"} }

	window, _ := profile.ShowKey(1, 24, start)
	floor := func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("1", 1000)} }
	badv := func(r *openrtb.Request) { r.BlockedDomains = []string{"bad.example"} }
	otherSize := func(r *openrtb.Request) { r.Imps[0].Sizes = []openrtb.Size{{W: 1, H: 1}} }

	cases := []struct {
		name    string
		list    campaigns
		request []func(*openrtb.Request)
		shows   uint32
		want    Reason
	}{
		{"no campaign for the size", campaigns{campaign(1)}, []func(*openrtb.Request){otherSize}, 0, NoCandidates},
		{"empty snapshot", campaigns{}, nil, 0, NoCandidates},
		{"region", campaigns{campaign(1, elsewhere)}, nil, 0, NoCandidates},
		{"inactive", campaigns{campaign(1, inactive)}, nil, 0, NoCandidates},
		{"not started", campaigns{campaign(1, func(x *dspv1.Campaign) { x.StartsMs = start.UnixMilli() + 1 })}, nil, 0, NoCandidates},
		{"ended", campaigns{campaign(1, func(x *dspv1.Campaign) { x.EndsMs = start.UnixMilli() })}, nil, 0, NoCandidates},
		{"no advertiser", campaigns{campaign(1, func(x *dspv1.Campaign) { x.AdvertiserId = 0 })}, nil, 0, NoCandidates},
		{"no campaign number", campaigns{campaign(0)}, nil, 0, NoCandidates},
		{"domain lists", campaigns{campaign(1, denied), campaign(4, denied)}, nil, 0, BlockedDomain},
		{"no share", campaigns{campaign(noShare)}, nil, 0, FilteredBudget},
		{"pace", campaigns{campaign(paceZero, func(x *dspv1.Campaign) { x.PacingAsap = false })}, nil, 0, FilteredPace},
		{"floor above max_bid", campaigns{campaign(1, dear)}, []func(*openrtb.Request){floor}, 0, FilteredFloor},
		{"badv", campaigns{campaign(1, banned)}, []func(*openrtb.Request){badv}, 0, FilteredPolicy},
		{"bcat of a parent", campaigns{campaign(1, func(x *dspv1.Campaign) { x.Creatives[0].IabCategories = []string{"IAB25-3"} })},
			[]func(*openrtb.Request){func(r *openrtb.Request) { r.BlockedCategories = []string{"IAB25"} }}, 0, FilteredPolicy},
		{"creative without a number", campaigns{campaign(1, func(x *dspv1.Campaign) { x.Creatives[0].Id = 0 })}, nil, 0, FilteredPolicy},
		{"frequency", campaigns{campaign(1, capped)}, nil, 1, FilteredFreq},
		{"frequency without a window", campaigns{campaign(1, func(x *dspv1.Campaign) { x.FreqCount = 3 })}, nil, 0, FilteredFreq},
		{"value below the floor", campaigns{campaign(1, poor)}, []func(*openrtb.Request){floor}, 0, LowValue},
		// The order of the filters.
		{"inactive before budget", campaigns{campaign(noShare, inactive)}, nil, 0, NoCandidates},
		{"budget before pace", campaigns{campaign(noShare, func(x *dspv1.Campaign) { x.PacingAsap = false }, dear)},
			[]func(*openrtb.Request){floor}, 0, FilteredBudget},
		{"pace before floor", campaigns{campaign(paceZero, func(x *dspv1.Campaign) { x.PacingAsap = false }, dear)},
			[]func(*openrtb.Request){floor}, 0, FilteredPace},
		{"floor before policy", campaigns{campaign(1, dear, banned)}, []func(*openrtb.Request){floor, badv}, 0, FilteredFloor},
		{"policy before frequency", campaigns{campaign(1, banned, capped)}, []func(*openrtb.Request){badv}, 1, FilteredPolicy},
		// The last filter that left nobody.
		{"furthest of two", campaigns{campaign(1, banned), campaign(noShare)}, []func(*openrtb.Request){badv}, 0, FilteredPolicy},
		{"furthest of two, any order", campaigns{campaign(noShare), campaign(1, banned)}, []func(*openrtb.Request){badv}, 0, FilteredPolicy},
		// Parse had the last word.
		{"all skipped", campaigns{campaign(1)}, []func(*openrtb.Request){func(r *openrtb.Request) {
			r.Imps = nil
			r.Skipped = []openrtb.Skipped{{ImpID: "a", Reason: openrtb.UnsupportedImp}, {ImpID: "b", Reason: openrtb.NoSize}}
			r.LastSkipped = true
		}}, 0, openrtb.NoSize},
		{"last impression skipped", campaigns{campaign(1, inactive)}, []func(*openrtb.Request){func(r *openrtb.Request) {
			r.Skipped = []openrtb.Skipped{{ImpID: "b", Reason: openrtb.UnsupportedImp}}
			r.LastSkipped = true
		}}, 0, openrtb.UnsupportedImp},
		{"first impression skipped", campaigns{campaign(1, inactive)}, []func(*openrtb.Request){func(r *openrtb.Request) {
			r.Skipped = []openrtb.Skipped{{ImpID: "b", Reason: openrtb.UnsupportedImp}}
		}}, 0, NoCandidates},
		{"last of two impressions", campaigns{campaign(1, dear)}, []func(*openrtb.Request){func(r *openrtb.Request) {
			r.Imps = []openrtb.Imp{{ID: "a", Sizes: []openrtb.Size{{W: 1, H: 1}}}, imp("b", 1000)}
		}}, 0, FilteredFloor},
		{"last of two has no supply", campaigns{campaign(1, dear)}, []func(*openrtb.Request){func(r *openrtb.Request) {
			r.Imps = []openrtb.Imp{imp("a", 1000), {ID: "b", Sizes: []openrtb.Size{{W: 1, H: 1}}}}
		}}, 0, NoCandidates},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.list)
			h.shares.none[noShare] = true
			h.shares.pace[paceZero] = 0
			h.fetch.p = profile.Profile{Shows: map[uint64]uint32{window: tc.shows}}
			if res := h.handle(newRequest(tc.request...)); res.Reason != tc.want {
				t.Errorf("reason %q, want %q", res.Reason, tc.want)
			}
		})
	}
}

func TestReasonsBeforeTheFilters(t *testing.T) {
	if res := newHarness(t, nil).handle(newRequest()); res.Reason != StaleSnapshot {
		t.Errorf("without a snapshot: %q", res.Reason)
	}
	h := newHarness(t, campaigns{campaign(1)})
	for _, within := range []time.Duration{-time.Second, 0, 4 * time.Millisecond} {
		if res := h.handle(newRequest(), within); res.Reason != Deadline || h.fetch.calls != 0 {
			t.Errorf("%v left: %q, %d profile calls", within, res.Reason, h.fetch.calls)
		}
	}
	if res := h.handle(newRequest(), 5*time.Millisecond); res.Reason != "" {
		t.Errorf("the minimal time is enough: %q", res.Reason)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := h.engine.Handle(ctx, &Request{OpenRTB: newRequest(), Deadline: start.Add(time.Second)}, h.fetch)
	if err != nil || res.Reason != Deadline {
		t.Errorf("cancelled: %v, %v", res, err)
	}
}

func TestBudgetFilterAsksForAShare(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1), campaign(2), campaign(3), campaign(4, func(c *dspv1.Campaign) { c.Active = false })})
	h.shares.none[1] = true
	h.shares.left[2] = 199_999 // below max_bid
	h.shares.left[3] = 200_000
	h.shares.none[4] = true
	res := h.handle(newRequest())
	if len(res.Bids) != 1 || res.Bids[0].Token.CampaignID != 3 {
		t.Fatalf("%+v", res.Bids)
	}
	var wanted []uint32
	for _, w := range h.shares.wanted {
		k := w.key
		if w.maxBid != 200_000 {
			t.Errorf("campaign %d wanted for a bid of %d, max_bid is 200000", k.CampaignID, w.maxBid)
		}
		if k.Day != 20300102 || k.AdvertiserID != 100+k.CampaignID {
			t.Errorf("key %+v", k)
		}
		wanted = append(wanted, k.CampaignID)
	}
	if !slices.Equal(wanted, []uint32{1, 2}) {
		t.Errorf("wanted %v", wanted)
	}
}

func TestPaceIsAChance(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1, func(c *dspv1.Campaign) { c.PacingAsap = false })})
	h.shares.pace[1] = 250_000
	bids := 0
	const n = 4000
	for range n {
		bids += len(h.handle(newRequest()).Bids)
	}
	if bids < n/4-150 || bids > n/4+150 {
		t.Errorf("%d bids of %d at a pace of a quarter", bids, n)
	}
	asap := newHarness(t, campaigns{campaign(1)})
	asap.shares.pace[1] = 0
	if res := asap.handle(newRequest()); len(res.Bids) != 1 {
		t.Error("asap takes part whatever the pace:", res.Reason)
	}
}

func TestRandomCandidatesAndTopK(t *testing.T) {
	var list campaigns
	for id := range uint32(20) {
		list = append(list, campaign(id+1, func(c *dspv1.Campaign) { c.GoalPriceMicros = int64(c.Id) * 1_000_000 }))
	}
	h := newHarness(t, list, func(o *Options) { o.MaxCandidates, o.TopK = 5, 3 })
	winners := map[uint32]int{}
	for range 2000 {
		res := h.handle(newRequest())
		if res.Candidates.Filtered != 20 || res.Candidates.Kept != 5 || res.Candidates.Top != 3 {
			t.Fatalf("candidates %+v", res.Candidates)
		}
		winners[res.Bids[0].Token.CampaignID]++
	}
	// The best of a random five of twenty: never one of the four worst, and the
	// best of all in a quarter of the cases.
	for id := range uint32(4) {
		if winners[id+1] != 0 {
			t.Errorf("campaign %d won", id+1)
		}
	}
	if winners[20] < 350 || winners[20] > 650 || len(winners) < 8 {
		t.Errorf("winners %v", winners)
	}

	// The exact model is asked for the top_k only, and its answer decides.
	var asked []uint32
	h = newHarness(t, campaigns{
		campaign(1, goal(dspv1.Goal_GOAL_CPC, 1_000_000)), campaign(2, goal(dspv1.Goal_GOAL_CPC, 2_000_000)),
		campaign(3, goal(dspv1.Goal_GOAL_CPC, 3_000_000)),
	}, func(o *Options) {
		o.TopK = 2
		o.Model = fakeModel{
			light: func(*model.Input) model.Estimate { return model.Estimate{PCTR: 0.01} },
			exact: func(in *model.Input) model.Estimate {
				asked = append(asked, in.Campaign.GetId())
				if in.Campaign.GetId() == 2 {
					return model.Estimate{PCTR: 0.05}
				}
				return model.Estimate{PCTR: 0.001}
			},
		}
	})
	res := h.handle(newRequest())
	slices.Sort(asked)
	if !slices.Equal(asked, []uint32{2, 3}) || res.Bids[0].Token.CampaignID != 2 || res.Bids[0].Token.BidPriceMicros != 100_000 {
		t.Errorf("asked %v, bid %+v", asked, res.Bids[0].Token)
	}
}

func goal(g dspv1.Goal, price int64) func(*dspv1.Campaign) {
	return func(c *dspv1.Campaign) { c.Goal, c.GoalPriceMicros = g, price }
}

func TestLightOnlyBelow20ms(t *testing.T) {
	exact := 0
	h := newHarness(t, campaigns{campaign(1, goal(dspv1.Goal_GOAL_CPC, 1_000_000))}, func(o *Options) {
		o.Model = fakeModel{
			light: func(*model.Input) model.Estimate { return model.Estimate{PCTR: 0.01} },
			exact: func(*model.Input) model.Estimate { exact++; return model.Estimate{PCTR: 0.02} },
		}
	})
	short := h.handle(newRequest(), 20*time.Millisecond-1)
	if !short.LightOnly || exact != 0 || short.Bids[0].Token.BidPriceMicros != 10_000 {
		t.Errorf("below 20 ms: light %v, exact %d, price %d", short.LightOnly, exact, short.Bids[0].Token.BidPriceMicros)
	}
	long := h.handle(newRequest(), 20*time.Millisecond)
	if long.LightOnly || exact != 1 || long.Bids[0].Token.BidPriceMicros != 20_000 {
		t.Errorf("20 ms: light %v, exact %d", long.LightOnly, exact)
	}
}

func TestNoModel(t *testing.T) {
	// Without any model the stub answers: 100 rubles a click at pCTR 0.005.
	h := newHarness(t, campaigns{campaign(1, goal(dspv1.Goal_GOAL_CPC, 10_000_000))})
	if p := h.handle(newRequest()).Bids[0].Token.BidPriceMicros; p != 50_000 {
		t.Error("price", p)
	}
	// Without an exact model the light estimate stays.
	h = newHarness(t, campaigns{campaign(1, goal(dspv1.Goal_GOAL_CPC, 10_000_000))}, func(o *Options) {
		o.Model = fakeModel{noExact: true}
	})
	if p := h.handle(newRequest()).Bids[0].Token.BidPriceMicros; p != 50_000 {
		t.Error("price", p)
	}
}

// The deadline is checked before the profile, before the exact model and at the
// end.
func TestDeadline(t *testing.T) {
	cases := map[string]func(h *harness, o *fakeModel){
		"during the profile": func(*harness, *fakeModel) {},
		"during the light model": func(h *harness, m *fakeModel) {
			m.light = func(*model.Input) model.Estimate { h.clock.Add(time.Second); return model.Estimate{} }
			m.exact = func(*model.Input) model.Estimate {
				h.t.Error("the exact model after the deadline")
				return model.Estimate{}
			}
		},
		"during the response": func(h *harness, _ *fakeModel) { h.builder.after = func() { h.clock.Add(time.Second) } },
	}
	for name, arrange := range cases {
		t.Run(name, func(t *testing.T) {
			m := &fakeModel{}
			h := newHarness(t, campaigns{campaign(1), campaign(2)}, func(o *Options) { o.Model = lazy{m} })
			arrange(h, m)
			fetch := fetchFunc(func(context.Context, token.UserID) (profile.Profile, error) {
				if name == "during the profile" {
					h.clock.Add(time.Second)
				}
				return profile.Profile{}, nil
			})
			r := newRequest(func(r *openrtb.Request) { r.Imps = append(r.Imps, imp("2", 0)) })
			res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: r, Deadline: start.Add(45 * time.Millisecond)}, fetch)
			if err != nil || res.Reason != Deadline || res.Body != nil || len(res.Bids) != 0 {
				t.Fatalf("%+v, %v", res, err)
			}
			if name != "during the response" && len(h.shares.reserved) != 0 {
				t.Error("reserved after the deadline")
			}
		})
	}
}

// lazy reads the fake model at the time of the call.
type lazy struct{ m *fakeModel }

func (l lazy) Version() uint32                              { return 0 }
func (l lazy) Light(in *model.Input) model.Estimate         { return l.m.Light(in) }
func (l lazy) Exact(in *model.Input) (model.Estimate, bool) { return l.m.Exact(in) }
func (l lazy) Win(e uint16, s openrtb.Size) model.Win       { return l.m.Win(e, s) }

// The first impression is already reserved when the time of the second ends.
func TestDeadlineDropsEveryBid(t *testing.T) {
	var h *harness
	calls := 0
	h = newHarness(t, campaigns{campaign(1), campaign(2)}, func(o *Options) {
		o.Model = fakeModel{light: func(*model.Input) model.Estimate {
			if calls++; calls > 2 {
				h.clock.Add(time.Second)
			}
			return model.Estimate{}
		}}
	})
	res := h.handle(newRequest(func(r *openrtb.Request) { r.Imps = append(r.Imps, imp("2", 0)) }))
	if res.Reason != Deadline || len(h.shares.reserved) != 1 || h.builder.calls != 0 {
		t.Errorf("%q, %d reserved, %d responses", res.Reason, len(h.shares.reserved), h.builder.calls)
	}
}

// I8: every combination of the flags of TZ 5, from the body of the request on.
func TestNoProfileWithoutConsent(t *testing.T) {
	flags := []string{`"regs":{"coppa":1}`, `"regs":{"gdpr":1}`, `"device":{"lmt":1}`, `"device":{"dnt":1}`, `no buyeruid`}
	h := newHarness(t, campaigns{campaign(1), campaign(2, func(c *dspv1.Campaign) { c.FreqCount, c.FreqHours = 5, 24 })})
	for mask := range 1 << len(flags) {
		for _, gdprConsent := range []bool{false, true} {
			set := func(i int) bool { return mask&(1<<i) != 0 }
			body := map[string]any{"id": "r", "imp": []any{map[string]any{"id": "1", "banner": map[string]any{"w": 300, "h": 250}}}}
			regs, device, user := map[string]any{}, map[string]any{}, map[string]any{}
			if set(0) {
				regs["coppa"] = 1
			}
			if set(1) {
				regs["gdpr"] = 1
			}
			if set(2) {
				device["lmt"] = 1
			}
			if set(3) {
				device["dnt"] = 1
			}
			if !set(4) {
				user["buyeruid"] = "0123456789abcdef0123456789abcdef"
			}
			if gdprConsent {
				user["consent"] = "yes"
			}
			body["regs"], body["device"], body["user"] = regs, device, user
			data, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			r, err := openrtb.Parse(data, newRequest().Exchange, 4)
			if err != nil {
				t.Fatal(err)
			}
			allowed := !set(0) && !set(2) && !set(3) && !set(4) && (!set(1) || gdprConsent)

			h.fetch.calls = 0
			res := h.handle(r)
			want := 0
			if allowed {
				want = 1
			}
			if h.fetch.calls != want {
				t.Fatalf("mask %b, gdpr consent %v: %d profile calls, want %d", mask, gdprConsent, h.fetch.calls, want)
			}
			tok := opened(t, res)["1"]
			if (tok.UserID != token.UserID{}) != allowed {
				t.Fatalf("mask %b: user number in the token, consent %v", mask, allowed)
			}
			// Without consent there is no frequency capped campaign.
			if !allowed && tok.CampaignID != 1 {
				t.Fatalf("mask %b: campaign %d without consent", mask, tok.CampaignID)
			}
		}
	}
}

// I3: at most one profile call, whatever the number of impressions.
func TestOneProfileCall(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1), campaign(2)})
	res := h.handle(newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("1", 0), imp("2", 0), imp("3", 0)} }))
	if h.fetch.calls != 1 || res.Profile != ProfileOK {
		t.Errorf("%d calls, %q", h.fetch.calls, res.Profile)
	}
	// Nothing to bid on: no call at all.
	h.fetch.calls = 0
	res = h.handle(newRequest(func(r *openrtb.Request) { r.Imps[0].Sizes = []openrtb.Size{{W: 1, H: 1}} }))
	if h.fetch.calls != 0 || res.Profile != ProfileSkipped {
		t.Errorf("%d calls, %q", h.fetch.calls, res.Profile)
	}
}

func TestProfileOutcomes(t *testing.T) {
	segment := func(c *dspv1.Campaign) { c.Targeting.SegmentsAny = []uint32{5} }
	not := func(c *dspv1.Campaign) { c.Targeting.SegmentsNone = []uint32{6} }
	cappedAt := func(c *dspv1.Campaign) { c.FreqCount, c.FreqHours = 2, 1 }
	list := campaigns{campaign(1), campaign(2, segment), campaign(3, not), campaign(4, cappedAt)}
	window, _ := profile.ShowKey(4, 1, start)

	for name, c := range map[string]struct {
		profile profile.Profile
		err     error
		outcome ProfileOutcome
		passed  []uint32
	}{
		"empty":           {profile.Profile{}, nil, ProfileOK, []uint32{1, 3, 4}},
		"segments":        {profile.Profile{Segments: []uint32{5, 6}}, nil, ProfileOK, []uint32{1, 2, 4}},
		"one show of two": {profile.Profile{Shows: map[uint64]uint32{window: 1}}, nil, ProfileOK, []uint32{1, 3, 4}},
		"cap reached":     {profile.Profile{Shows: map[uint64]uint32{window: 2}}, nil, ProfileOK, []uint32{1, 3}},
		"error":           {profile.Profile{Segments: []uint32{5}}, errors.New("boom"), ProfileError, []uint32{1}},
		"timeout":         {profile.Profile{}, fmt.Errorf("read: %w", context.DeadlineExceeded), ProfileTimeout, []uint32{1}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, list)
			h.fetch.p, h.fetch.err = c.profile, c.err
			res := h.handle(newRequest())
			var passed []uint32
			for _, k := range h.shares.asked {
				// The budget filter sees those of the profile; the frequency is after it.
				if !slices.Contains(passed, k.CampaignID) {
					passed = append(passed, k.CampaignID)
				}
			}
			won := map[uint32]bool{}
			for range 200 {
				h.shares.asked = nil
				for _, b := range h.handle(newRequest(func(r *openrtb.Request) {
					r.Imps = []openrtb.Imp{imp("1", 0), imp("2", 0), imp("3", 0), imp("4", 0)}
				})).Bids {
					won[b.Token.CampaignID] = true
				}
			}
			var got []uint32
			for id := range won {
				got = append(got, id)
			}
			slices.Sort(got)
			if res.Profile != c.outcome || !slices.Equal(got, c.passed) {
				t.Errorf("%q, campaigns %v, want %q, %v", res.Profile, got, c.outcome, c.passed)
			}
		})
	}
	h := newHarness(t, list)
	res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: newRequest(), Deadline: start.Add(time.Second)}, nil)
	if err != nil || res.Profile != ProfileSkipped || res.Bids[0].Token.CampaignID != 1 {
		t.Errorf("no fetcher: %+v, %v", res, err)
	}
}

// The wait for the profile is its own limit or a quarter of the time left.
func TestProfileTimeout(t *testing.T) {
	for _, c := range []struct{ left, want time.Duration }{
		{45 * time.Millisecond, 10 * time.Millisecond},
		{20 * time.Millisecond, 5 * time.Millisecond},
	} {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t, campaigns{campaign(1)}, func(o *Options) {
				o.Now = time.Now
				var err error
				if o.Clock, err = bizclock.New(time.Now, bizclock.Settings{}); err != nil {
					t.Fatal(err)
				}
			})
			fetch := fetchFunc(func(ctx context.Context, _ token.UserID) (profile.Profile, error) {
				<-ctx.Done()
				return profile.Profile{}, ctx.Err()
			})
			res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: newRequest(), Deadline: time.Now().Add(c.left)}, fetch)
			if err != nil || res.Profile != ProfileTimeout || res.Stages.Profile != c.want || len(res.Bids) != 1 {
				t.Errorf("%v left: %q after %v, %d bids, %v", c.left, res.Profile, res.Stages.Profile, len(res.Bids), err)
			}
		})
	}
}

func TestOneImpressionForACampaign(t *testing.T) {
	two := newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("a", 0), imp("b", 0), imp("c", 0)} })
	h := newHarness(t, campaigns{campaign(1), campaign(2)})
	res := h.handle(two)
	got := opened(t, res)
	if len(got) != 2 || got["a"].CampaignID == got["b"].CampaignID || got["a"].BidID == got["b"].BidID {
		t.Fatalf("%+v", got)
	}
	// One response and one number for each bid.
	if h.builder.calls != 1 || h.shares.tries != 2 {
		t.Errorf("%d responses, %d reservations", h.builder.calls, h.shares.tries)
	}
	// And the memory of one request does not reach the next.
	if res = h.handle(two); len(res.Bids) != 2 {
		t.Error("second request:", res.Reason)
	}
}

// The floor of its own impression, not of another one.
func TestFloorOfTheImpression(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1), campaign(2, goal(dspv1.Goal_GOAL_CPM, 50_000_000))})
	res := h.handle(newRequest(func(r *openrtb.Request) {
		r.Imps = []openrtb.Imp{imp("low", 10), imp("high", 60_000)}
	}))
	// Campaign 1 is worth 100 000 and takes "low"; campaign 2 is worth 50 000,
	// below the floor of "high".
	if len(res.Bids) != 1 || res.Bids[0].ImpID != "low" {
		t.Fatalf("%+v", res.Bids)
	}
	res = h.handle(newRequest(func(r *openrtb.Request) {
		r.Imps = []openrtb.Imp{imp("high", 60_000), imp("low", 10)}
	}))
	got := opened(t, res)
	if got["high"].CampaignID != 1 || got["low"].CampaignID != 2 || got["low"].BidPriceMicros != 50_000 {
		t.Errorf("%+v", got)
	}
}

func TestRefusedReservationGoesToTheNext(t *testing.T) {
	var list campaigns
	for id := range uint32(5) {
		list = append(list, campaign(id+1, goal(dspv1.Goal_GOAL_CPM, int64(10-id)*10_000_000)))
	}
	for refused := range 6 {
		h := newHarness(t, list)
		for id := range uint32(refused) {
			h.shares.refuse[id+1] = true
		}
		res := h.handle(newRequest())
		if refused < 3 {
			if len(res.Bids) != 1 || res.Bids[0].Token.CampaignID != uint32(refused+1) || res.LeaseRejects != refused {
				t.Errorf("%d refused: %+v", refused, res)
			}
			continue
		}
		// Three attempts and no more.
		if res.Reason != FilteredBudget || res.LeaseRejects != 3 || h.shares.tries != 3 || h.builder.calls != 0 {
			t.Errorf("%d refused: %q, %d rejects, %d tries", refused, res.Reason, res.LeaseRejects, h.shares.tries)
		}
	}
}

// Run with -race: the price is taken at once, so that requests together never
// get more than the share has.
func TestReservationRace(t *testing.T) {
	const limit, price = 1_000_000, 100_000
	h := newHarness(t, campaigns{campaign(1, func(c *dspv1.Campaign) { c.MaxBidMicros = price })})
	h.shares.left[1] = limit
	var wg sync.WaitGroup
	var mu sync.Mutex
	var spent int64
	for range 8 {
		wg.Go(func() {
			for range 50 {
				res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: newRequest(), Deadline: start.Add(time.Second)}, h.fetch)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				for _, b := range res.Bids {
					spent += b.Token.BidPriceMicros
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if spent != limit || h.shares.left[1] != 0 {
		t.Errorf("spent %d of %d, left %d", spent, limit, h.shares.left[1])
	}
}

// Requests and snapshots at once.
func TestSwapOfTheSnapshot(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1)})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 100 {
			var list campaigns
			for id := range uint32(1 + i%3*70) {
				list = append(list, campaign(id+1))
			}
			h.engine.SetSnapshot(&dspv1.Snapshot{Version: uint64(10 + i), Campaigns: list})
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 200 {
				res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: newRequest(), Deadline: start.Add(time.Second)}, h.fetch)
				if err != nil || len(res.Bids) != 1 {
					t.Error(res, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// At time_scale 60 the number of the bid has the technical time and the budget
// day the business one, in the zone of the advertiser.
func TestBusinessAndTechnicalTime(t *testing.T) {
	// Business time starts at 2030-01-02 20:59 UTC, a minute before midnight in
	// Moscow.
	epoch := time.Date(2030, 1, 2, 20, 59, 0, 0, time.UTC)
	h := newHarness(t, campaigns{
		campaign(1, func(c *dspv1.Campaign) { c.Timezone = "Europe/Moscow" }),
		campaign(2),
	}, func(o *Options) {
		var err error
		o.Clock, err = bizclock.New(time.Now, bizclock.Settings{
			EpochMS: epoch.UnixMilli(), StartedMS: start.UnixMilli(), TimeScale: 60,
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	r := newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("1", 0), imp("2", 0)} })
	check := func(moscow, utc uint32) {
		t.Helper()
		h.shares.asked, h.shares.reserved = nil, nil
		res := h.handle(r)
		got := map[uint32]uint32{}
		for _, b := range res.Bids {
			tok := b.Token
			got[tok.CampaignID] = tok.BudgetDay
			if tok.BidMS != uint64(h.clock.Now().UnixMilli()) {
				t.Errorf("bid_ms %d is not the technical time %d", tok.BidMS, h.clock.Now().UnixMilli())
			}
		}
		if got[1] != moscow || got[2] != utc {
			t.Errorf("budget days %v, want %d and %d", got, moscow, utc)
		}
		// The token names the day of the share reserved from, and the second of
		// its open bids is that of the number.
		for _, res1 := range h.shares.reserved {
			for _, b := range res.Bids {
				if b.Token.CampaignID == res1.key.CampaignID &&
					(b.Token.BudgetDay != res1.key.Day || b.Token.BidMS != uint64(res1.at.UnixMilli()) || b.Token.BidPriceMicros != res1.price) {
					t.Errorf("token %+v, reservation %+v", b.Token, res1)
				}
			}
		}
		for _, k := range h.shares.asked {
			if want := map[uint32]uint32{1: moscow, 2: utc}[k.CampaignID]; k.Day != want {
				t.Errorf("share of day %d asked, want %d", k.Day, want)
			}
		}
	}
	check(20300102, 20300102)
	h.clock.Add(time.Second) // a business minute
	check(20300103, 20300102)
	h.clock.Add(3 * time.Minute) // three business hours
	check(20300103, 20300103)
}

// The clock moves while the request is in work: the budget day stays that of
// the one reading of business time, and the number of the bid has the instant of
// its reservation.
func TestTimeMovesInsideARequest(t *testing.T) {
	// A millisecond before midnight in Moscow, the end of a second too.
	before := time.Date(2030, 1, 2, 20, 59, 59, 999e6, time.UTC)
	moscow := func(c *dspv1.Campaign) { c.Timezone = "Europe/Moscow" }
	for _, where := range []string{"in the model", "after a reservation"} {
		t.Run(where, func(t *testing.T) {
			var h *harness
			h = newHarness(t, campaigns{campaign(1, moscow), campaign(2, moscow)}, func(o *Options) {
				if where == "in the model" {
					o.Model = fakeModel{light: func(*model.Input) model.Estimate {
						h.clock.Add(2 * time.Millisecond)
						return model.Estimate{}
					}}
				}
			})
			if where == "after a reservation" {
				h.shares.after = func() { h.clock.Add(2 * time.Millisecond) }
			}
			h.clock.t = before
			res := h.handle(newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("1", 0), imp("2", 0)} }))
			if len(res.Bids) != 2 || len(h.shares.reserved) != 2 || !h.clock.Now().After(before) {
				t.Fatalf("the test checks nothing: %+v", res)
			}
			for _, k := range h.shares.asked {
				if k.Day != 20300102 {
					t.Errorf("share of day %d asked", k.Day)
				}
			}
			for i, b := range res.Bids {
				r := h.shares.reserved[i]
				if b.Token.BudgetDay != 20300102 || r.key.Day != 20300102 {
					t.Errorf("bid %d: day %d in the token, %d reserved", i, b.Token.BudgetDay, r.key.Day)
				}
				// The second of the open bids is bid_ms / 1000.
				if b.Token.BidMS != uint64(r.at.UnixMilli()) || !r.at.After(before) && where == "in the model" {
					t.Errorf("bid %d: bid_ms %d, reserved at %d, started at %d",
						i, b.Token.BidMS, r.at.UnixMilli(), before.UnixMilli())
				}
			}
		})
	}
}

// The share pays the price of the token, the explored one.
func TestReservationTakesTheFinalPrice(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1)}, func(o *Options) { o.ExplorePPM = ppm })
	const limit = 100_000_000
	h.shares.left[1] = limit
	var spent int64
	differ := 0
	for i := range 100 {
		b := h.handle(newRequest()).Bids[0]
		if got := h.shares.reserved[i].price; got != b.Token.BidPriceMicros {
			t.Fatalf("reserved %d for a bid of %d", got, b.Token.BidPriceMicros)
		}
		spent += b.Token.BidPriceMicros
		if b.Token.BidPriceMicros != b.Quote.PriceMicros {
			differ++
		}
	}
	if h.shares.left[1] != limit-spent || differ < 90 {
		t.Errorf("left %d after %d, %d prices explored", h.shares.left[1], spent, differ)
	}
}

// The time may run out between the start and the reading of the profile.
func TestNoProfileCallAfterTheDeadline(t *testing.T) {
	reads := 0
	h := newHarness(t, campaigns{campaign(1)}, func(o *Options) {
		o.Now = func() time.Time {
			if reads++; reads == 1 {
				return start
			}
			return start.Add(time.Second)
		}
	})
	res, err := h.engine.Handle(context.Background(),
		&Request{OpenRTB: newRequest(), Deadline: start.Add(45 * time.Millisecond)}, h.fetch)
	if err != nil || res.Reason != Deadline || h.fetch.calls != 0 {
		t.Errorf("%+v, %v, %d profile calls", res, err, h.fetch.calls)
	}
}

// The share must be of max_bid (TZ 6.1), even when the global cap is below it.
func TestShareOfMaxBidAboveTheGlobalCap(t *testing.T) {
	const global, maxBid = 5_000_000, 10_000_000
	h := newHarness(t, campaigns{campaign(1, func(c *dspv1.Campaign) { c.MaxBidMicros = maxBid })})
	h.shares.left[1] = maxBid - 1
	res := h.handle(newRequest())
	if res.Reason != FilteredBudget || len(h.shares.wanted) != 1 || h.shares.wanted[0].maxBid != maxBid {
		t.Errorf("a share of %d with the cap %d: %q, wanted %+v", int64(maxBid-1), global, res.Reason, h.shares.wanted)
	}
	h.shares.left[1] = maxBid
	if res = h.handle(newRequest()); len(res.Bids) != 1 {
		t.Error("a share of max_bid:", res.Reason)
	}
}

// Dates and hours of campaigns are of business time.
func TestActivityIsOfBusinessTime(t *testing.T) {
	epoch := start.AddDate(1, 0, 0)
	h := newHarness(t, campaigns{campaign(1, func(c *dspv1.Campaign) { c.StartsMs = epoch.UnixMilli() })}, func(o *Options) {
		var err error
		o.Clock, err = bizclock.New(time.Now, bizclock.Settings{EpochMS: epoch.UnixMilli(), StartedMS: start.UnixMilli(), TimeScale: 60})
		if err != nil {
			t.Fatal(err)
		}
	})
	if res := h.handle(newRequest()); len(res.Bids) != 1 {
		t.Error(res.Reason)
	}
}

func TestLargeBuffersAreDropped(t *testing.T) {
	if got := trim(make([]byte, 10, maxPooledBytes)); got == nil || len(got) != 0 {
		t.Error("a buffer of the limit is kept")
	}
	if trim(make([]byte, 10, maxPooledBytes+1)) != nil {
		t.Error("a larger buffer is kept")
	}
	if trim(make([]uint64, maxPooledBytes/8+1)) != nil {
		t.Error("the limit is in bytes, not in elements")
	}
}

// Nothing of the request is left in the memory that goes back to the pool.
func TestScratchKeepsNothing(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1), campaign(2)})
	h.fetch.p = profile.Profile{Segments: []uint32{5}, Shows: map[uint64]uint32{1: 1}}
	s := new(scratch)
	r := newRequest(func(r *openrtb.Request) { r.Imps = []openrtb.Imp{imp("secret-imp", 0), imp("2", 0)} })
	res, err := h.engine.handle(context.Background(), s, &Request{OpenRTB: r, Deadline: start.Add(time.Second)}, h.fetch)
	if err != nil || len(res.Bids) != 2 {
		t.Fatal(res, err)
	}
	if s.input.Request == nil || len(s.bids) != 2 {
		t.Fatal("the test checks too little")
	}
	s.reset()
	v := reflect.ValueOf(s).Elem()
	for i := range v.NumField() {
		f, name := v.Field(i), v.Type().Field(i).Name
		if f.Kind() != reflect.Slice {
			if !f.IsZero() {
				t.Errorf("field %s is kept", name)
			}
			continue
		}
		if f.Len() != 0 {
			t.Errorf("field %s has %d elements", name, f.Len())
		}
		all := f.Slice(0, f.Cap())
		for j := range all.Len() {
			if !all.Index(j).IsZero() {
				t.Errorf("field %s keeps element %d", name, j)
				break
			}
		}
	}
}

// The result of a request is not reused by the next one.
func TestResultBelongsToTheCaller(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1)})
	first := h.handle(newRequest())
	body, bid := strings.Clone(string(first.Body)), first.Bids[0]
	h.handle(newRequest(func(r *openrtb.Request) { r.Imps[0].ID = "other" }))
	if string(first.Body) != body || first.Bids[0] != bid {
		t.Error("the first result changed")
	}
}

func TestBuildErrorIsReturned(t *testing.T) {
	h := newHarness(t, campaigns{campaign(1)}, func(o *Options) { o.Builder = failing{} })
	res, err := h.engine.Handle(context.Background(), &Request{OpenRTB: newRequest(), Deadline: start.Add(time.Second)}, h.fetch)
	if res != nil || !errors.Is(err, errBuild) {
		t.Error(res, err)
	}
}

var errBuild = errors.New("no response")

type failing struct{}

func (failing) Build(*openrtb.Request, []openrtb.Bid) ([]byte, error) { return nil, errBuild }

func TestOptions(t *testing.T) {
	good := newHarness(t, nil).options
	for name, spoil := range map[string]func(*Options){
		"no time":         func(o *Options) { o.Now = nil },
		"no clock":        func(o *Options) { o.Clock = nil },
		"no shares":       func(o *Options) { o.Shares = nil },
		"no builder":      func(o *Options) { o.Builder = nil },
		"negative time":   func(o *Options) { o.MinTime = -1 },
		"profile timeout": func(o *Options) { o.ProfileTimeout = 0 },
		"max candidates":  func(o *Options) { o.MaxCandidates = 0 },
		"top k":           func(o *Options) { o.TopK = 0 },
		"grid":            func(o *Options) { o.ShadingGrid = 1 },
		"global max bid":  func(o *Options) { o.GlobalMaxBidMicros = 0 },
		"explore":         func(o *Options) { o.ExplorePPM = ppm + 1 },
	} {
		o := good
		spoil(&o)
		if _, err := New(o); err == nil {
			t.Error(name, "accepted")
		}
	}
}
