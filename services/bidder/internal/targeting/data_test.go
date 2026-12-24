package targeting

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// shape sets how much the random campaigns restrict and how wide the
// vocabularies are.
type shape struct {
	restrict float64 // chance that a campaign limits a dimension
	regions  int
	cats     int
	segments int // half of the draws go to the first five, the rest are rare
}

var (
	testZones = []string{"Europe/Moscow", "Asia/Kolkata", "America/New_York", "Asia/Kathmandu", "UTC"}
	testOS    = []string{"Windows", "Android", "iOS", "macOS", "Linux"}
	testLangs = []string{"ru", "en", "de", "zh"}
	testSizes = []Size{{300, 250}, {728, 90}, {320, 50}, {160, 600}, {970, 250}}
)

func pick[T any](r *rand.Rand, values []T) T { return values[r.IntN(len(values))] }

func some[T any](r *rand.Rand, p float64, most int, gen func() T) []T {
	if r.Float64() >= p {
		return nil
	}
	out := make([]T, 1+r.IntN(most))
	for i := range out {
		out[i] = gen()
	}
	return out
}

func randomCase(r *rand.Rand, s string) string {
	switch r.IntN(3) {
	case 0:
		return strings.ToUpper(s)
	case 1:
		return strings.ToLower(s)
	}
	return s
}

func segmentID(r *rand.Rand, s shape) uint32 {
	if r.IntN(2) == 0 {
		return uint32(1 + r.IntN(5))
	}
	return uint32(100 + r.IntN(s.segments))
}

func domainName(r *rand.Rand) string { return randomCase(r, fmt.Sprintf("site%d.example", r.IntN(8))) }

func randomCampaigns(r *rand.Rand, n int, s shape) []*dspv1.Campaign {
	p := s.restrict
	out := make([]*dspv1.Campaign, n)
	for i := range out {
		t := &dspv1.Targeting{
			ExchangeIds:   some(r, p, 2, func() uint32 { return uint32(1 + r.IntN(3)) }),
			Regions:       some(r, p, 6, func() string { return fmt.Sprintf("R%d", r.IntN(s.regions)) }),
			DeviceTypes:   some(r, p, 3, func() uint32 { return uint32(1 + r.IntN(5)) }),
			Os:            some(r, p, 3, func() string { return randomCase(r, pick(r, testOS)) }),
			Languages:     some(r, p, 2, func() string { return randomCase(r, pick(r, testLangs)) }),
			IabCategories: some(r, p, 6, func() string { return fmt.Sprintf("IAB%d", r.IntN(s.cats)) }),
			SegmentsAny:   some(r, p, 3, func() uint32 { return segmentID(r, s) }),
			SegmentsNone:  some(r, p, 2, func() uint32 { return segmentID(r, s) }),
			DomainsAllow:  some(r, p/2, 4, func() string { return domainName(r) }),
			DomainsDeny:   some(r, p, 3, func() string { return domainName(r) }),
		}
		if r.Float64() < p {
			// A block of hours for some days, so that many hours match.
			from, length := r.IntN(24), 6+r.IntN(18)
			for day := range 7 {
				if r.IntN(3) == 0 {
					continue
				}
				for h := range length {
					t.Hours = append(t.Hours, uint32((day*24+from+h)%168))
				}
			}
		}
		c := &dspv1.Campaign{
			Id: uint32(i + 1), Active: true, Goal: dspv1.Goal_GOAL_CPM,
			GoalPriceMicros: 1000, MaxBidMicros: 100, Timezone: pick(r, testZones), Targeting: t,
		}
		for range 1 + r.IntN(3) {
			size := pick(r, testSizes)
			c.Creatives = append(c.Creatives, &dspv1.Creative{Width: size.W, Height: size.H})
		}
		out[i] = c
	}
	return out
}

// maybe leaves the field empty now and then, and sometimes names a value that no
// campaign has.
func maybe(r *rand.Rand, value string) string {
	switch r.IntN(12) {
	case 0:
		return ""
	case 1:
		return "unknown"
	}
	return value
}

// randomRequest gives the user the given number of different segments.
func randomRequest(r *rand.Rand, s shape, segments int) (Request, string) {
	q := Request{
		Exchange:   uint32(r.IntN(10)+2) / 3, // 0 is rare, 1..3 common
		Region:     maybe(r, fmt.Sprintf("R%d", r.IntN(s.regions))),
		DeviceType: uint32(r.IntN(7)),
		OS:         maybe(r, randomCase(r, pick(r, testOS))),
		Language:   maybe(r, randomCase(r, pick(r, testLangs))),
		Time: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC).
			Add(time.Duration(r.Int64N(int64(365 * 24 * time.Hour)))),
	}
	for range r.IntN(4) {
		q.Sizes = append(q.Sizes, pick(r, testSizes))
	}
	for range r.IntN(4) {
		q.Categories = append(q.Categories, fmt.Sprintf("IAB%d", r.IntN(s.cats)))
	}
	for len(q.Segments) < segments {
		if id := segmentID(r, s); !slices.Contains(q.Segments, id) {
			q.Segments = append(q.Segments, id)
		}
	}
	return q, maybe(r, domainName(r))
}
