package targeting

// The check of one campaign after another, written from TZ 6.1 without the code
// of the index.

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
)

var naiveZones = map[string]*time.Location{}

func naiveZone(t testing.TB, name string) *time.Location {
	if z, ok := naiveZones[name]; ok {
		return z
	}
	z, err := time.LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	naiveZones[name] = z
	return z
}

func accepts[T comparable](list []T, value T) bool {
	var absent T
	return len(list) == 0 || value != absent && slices.Contains(list, value)
}

func acceptsFold(list []string, value string) bool {
	return len(list) == 0 || value != "" && slices.ContainsFunc(list, func(s string) bool { return strings.EqualFold(s, value) })
}

var dimensionNames = []string{
	"exchange", "size", "region", "device", "os", "language", "category", "hour",
	"segments_any", "segments_none", "domains_allow", "domains_deny",
}

// rejections returns the bits, by dimensionNames, of the rules the campaign
// rejects the request by.
func rejections(t testing.TB, c *dspv1.Campaign, q *Request, domain string) (failed uint) {
	g := c.GetTargeting()
	local := q.Time.In(naiveZone(t, c.GetTimezone()))
	days := map[time.Weekday]int{
		time.Monday: 0, time.Tuesday: 1, time.Wednesday: 2, time.Thursday: 3,
		time.Friday: 4, time.Saturday: 5, time.Sunday: 6,
	}
	hour := uint32(days[local.Weekday()]*24 + local.Hour())
	ok := []bool{
		accepts(g.GetExchangeIds(), q.Exchange),
		slices.ContainsFunc(c.GetCreatives(), func(cr *dspv1.Creative) bool {
			return slices.Contains(q.Sizes, Size{cr.GetWidth(), cr.GetHeight()})
		}),
		accepts(g.GetRegions(), q.Region),
		accepts(g.GetDeviceTypes(), q.DeviceType),
		acceptsFold(g.GetOs(), q.OS),
		acceptsFold(g.GetLanguages(), q.Language),
		len(g.GetIabCategories()) == 0 || slices.ContainsFunc(q.Categories, func(cat string) bool {
			return accepts(g.GetIabCategories(), cat)
		}),
		len(g.GetHours()) == 0 || slices.Contains(g.GetHours(), hour),
		len(g.GetSegmentsAny()) == 0 || slices.ContainsFunc(q.Segments, func(s uint32) bool {
			return slices.Contains(g.GetSegmentsAny(), s)
		}),
		!slices.ContainsFunc(q.Segments, func(s uint32) bool { return slices.Contains(g.GetSegmentsNone(), s) }),
		acceptsFold(g.GetDomainsAllow(), domain),
		domain == "" || len(g.GetDomainsDeny()) == 0 || !acceptsFold(g.GetDomainsDeny(), domain),
	}
	for i, passed := range ok {
		if !passed {
			failed |= 1 << i
		}
	}
	return failed
}

func TestIndexMatchesNaive(t *testing.T) {
	const campaigns, requests = 1000, 10000
	r := rand.New(rand.NewPCG(1, 2))
	s := shape{restrict: 0.25, regions: 12, cats: 12, segments: 300}
	all := randomCampaigns(r, campaigns, s)
	x, skipped := Build(all)
	if len(skipped) != 0 || x.Len() != campaigns {
		t.Fatalf("indexed %d, skipped %v", x.Len(), skipped)
	}
	// The data must reach both forms of a segment map and several zones.
	for name, m := range map[string]map[uint32]segment{"any": x.segmentAny, "none": x.segmentNot} {
		var dense, sparse int
		for _, seg := range m {
			if seg.dense != nil {
				dense++
			} else {
				sparse++
			}
		}
		if dense == 0 || sparse == 0 {
			t.Fatalf("segments_%s: %d bitmaps and %d lists, want both", name, dense, sparse)
		}
	}
	if len(x.zones) != len(testZones) {
		t.Fatalf("zones limited by hours: %d", len(x.zones))
	}

	dst, scratch := make(Set, x.Words()), make(Set, x.Words())
	var matches, matched, withSegments, mismatches int
	decisive := make([]int, len(dimensionNames)) // pairs rejected by this rule alone
	const domainRulesMask = 1<<10 | 1<<11
	for i := range requests {
		q, domain := randomRequest(r, s, r.IntN(8))
		set := x.Match(dst, scratch, &q)
		var wantPlain, want []int
		supply := false
		for n, c := range all {
			failed := rejections(t, c, &q, domain)
			if failed&3 == 0 { // exchange and size
				supply = true
			}
			if failed&^uint(domainRulesMask) == 0 {
				wantPlain = append(wantPlain, n)
			}
			if failed == 0 {
				want = append(want, n)
				if len(c.GetTargeting().GetSegmentsAny()) > 0 {
					withSegments++
				}
			} else if failed&(failed-1) == 0 {
				for d := range dimensionNames {
					if failed == 1<<d {
						decisive[d]++
					}
				}
			}
		}
		if got := numbers(set); !slices.Equal(got, wantPlain) {
			mismatches++
			t.Errorf("request %d %+v: Match gives %v, want %v", i, q, got, wantPlain)
		}
		x.FilterDomains(set, domain)
		if got := numbers(set); !slices.Equal(got, want) {
			mismatches++
			t.Errorf("request %d %+v, domain %q: after domains %v, want %v", i, q, domain, got, want)
		}
		if got := x.HasSupply(q.Exchange, q.Sizes); got != supply {
			mismatches++
			t.Errorf("request %d: HasSupply(%d, %v) = %v", i, q.Exchange, q.Sizes, got)
		}
		if mismatches > 5 {
			t.Fatal("too many differences")
		}
		matches += len(want)
		if len(want) > 0 {
			matched++
		}
	}

	share := float64(matches) / (campaigns * requests)
	t.Logf("share of matching pairs %.4f, requests with a match %d, matches with segments_any %d, decisive %v",
		share, matched, withSegments, decisive)
	if share < 0.005 || share > 0.5 || matched < requests/4 || withSegments < 1000 {
		t.Errorf("degenerate data: share %.4f, requests with a match %d, with segments %d", share, matched, withSegments)
	}
	for d, count := range decisive {
		if count < 500 {
			t.Errorf("%s alone rejects only %d pairs: the data does not test it", dimensionNames[d], count)
		}
	}
}

func numbers(s Set) []int {
	var out []int
	for n := s.Next(0); n >= 0; n = s.Next(n + 1) {
		out = append(out, n)
	}
	return out
}
