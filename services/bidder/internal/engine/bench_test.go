package engine

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/profile"
)

// benchCampaigns are 50 000 campaigns, of which a few hundred match a request,
// about 290 in TZ 6.1.
func benchCampaigns(r *rand.Rand) []*dspv1.Campaign {
	sizes := []openrtb.Size{{W: 300, H: 250}, {W: 728, H: 90}, {W: 320, H: 50}, {W: 160, H: 600}, {W: 970, H: 250}}
	zones := []string{"Europe/Moscow", "Asia/Kolkata", "Asia/Vladivostok", "Europe/Kaliningrad"}
	out := make([]*dspv1.Campaign, 50_000)
	for i := range out {
		c := campaign(uint32(i+1), func(c *dspv1.Campaign) {
			c.Goal = dspv1.Goal(1 + r.IntN(3))
			price := []int64{0, 20_000_000, 4_000_000, 200_000_000}[c.Goal]
			c.GoalPriceMicros = price/2 + r.Int64N(price)
			c.MaxBidMicros = 5 * 20_000
			c.Timezone = zones[r.IntN(len(zones))]
			c.PacingAsap = r.IntN(2) == 0
			for range 5 + r.IntN(2) {
				c.Targeting.Regions = append(c.Targeting.Regions, fmt.Sprintf("R%d", r.IntN(80)))
			}
			if r.IntN(10) < 8 {
				for range 20 {
					c.Targeting.IabCategories = append(c.Targeting.IabCategories, fmt.Sprintf("IAB%d", r.IntN(300)))
				}
			}
			if r.IntN(10) == 0 {
				c.Targeting.DomainsDeny = []string{"news.example", "other.example"}
			}
		})
		c.Creatives = nil
		for n := range 1 + r.IntN(3) {
			size := sizes[r.IntN(len(sizes))]
			c.Creatives = append(c.Creatives, &dspv1.Creative{
				Id: c.Id*10 + uint32(n), Width: size.W, Height: size.H,
				Adomain: "shop.example", ImageUrl: "https://cdn.example/c/9001.jpg",
			})
		}
		out[i] = c
	}
	return out
}

// One impression of a known user in a first price auction; the whole path with
// the stubs, the tokens and the response. Parsing is not in it.
func BenchmarkHandle(b *testing.B) {
	r := rand.New(rand.NewPCG(1, 2))
	clock, err := bizclock.New(time.Now, bizclock.Settings{})
	if err != nil {
		b.Fatal(err)
	}
	e, err := New(Options{
		Now: time.Now, Clock: clock, Shares: lease.Stub{}, Builder: builder(b),
		MinTime: 5 * time.Millisecond, ProfileTimeout: 10 * time.Millisecond,
		MaxCandidates: 1000, TopK: 30, ShadingGrid: 24, GlobalMaxBidMicros: 5_000_000, ExplorePPM: 20_000,
	})
	if err != nil {
		b.Fatal(err)
	}
	if skipped := e.SetSnapshot(&dspv1.Snapshot{Version: 1, Campaigns: benchCampaigns(r)}); len(skipped) != 0 {
		b.Fatal(skipped)
	}
	sizes := []openrtb.Size{{W: 300, H: 250}, {W: 728, H: 90}, {W: 320, H: 50}, {W: 160, H: 600}, {W: 970, H: 250}}
	requests := make([]*openrtb.Request, 1024)
	for i := range requests {
		requests[i] = newRequest(func(q *openrtb.Request) {
			q.AuctionType = openrtb.FirstPrice
			q.Imps = []openrtb.Imp{{ID: "1", Sizes: []openrtb.Size{sizes[r.IntN(len(sizes))]}, FloorMicros: 1000}}
			q.Region = fmt.Sprintf("R%d", r.IntN(80))
			q.Categories = []string{fmt.Sprintf("IAB%d", r.IntN(300))}
			q.DeviceType, q.OS, q.Language = 2, "Windows", "ru"
		})
	}
	var fetch profile.Stub
	var i, matches, bids int
	b.ReportAllocs()
	for b.Loop() {
		res, err := e.Handle(context.Background(), &Request{OpenRTB: requests[i%len(requests)], Deadline: time.Now().Add(45 * time.Millisecond)}, fetch)
		if err != nil {
			b.Fatal(err)
		}
		matches += res.Candidates.Index
		bids += len(res.Bids)
		i++
	}
	b.ReportMetric(float64(matches)/float64(i), "matches/op")
	b.ReportMetric(float64(bids)/float64(i), "bids/op")
}
