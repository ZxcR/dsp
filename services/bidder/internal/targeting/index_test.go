package targeting

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
)

var banner = Size{300, 250}

func campaign(id uint32, t *dspv1.Targeting) *dspv1.Campaign {
	return &dspv1.Campaign{
		Id: id, Goal: dspv1.Goal_GOAL_CPC, GoalPriceMicros: 1, MaxBidMicros: 1,
		Timezone: "UTC", Targeting: t,
		Creatives: []*dspv1.Creative{{Width: banner.W, Height: banner.H}},
	}
}

func build(t *testing.T, campaigns ...*dspv1.Campaign) *Index {
	t.Helper()
	x, skipped := Build(campaigns)
	if len(skipped) != 0 {
		t.Fatalf("skipped %v", skipped)
	}
	return x
}

// ids returns the ids of the campaigns that match. The buffers start dirty:
// Match must not depend on their content.
func ids(x *Index, q Request) []uint32 {
	dst, scratch := make(Set, x.Words()+1), make(Set, x.Words()+1)
	for i := range dst {
		dst[i], scratch[i] = ^uint64(0), ^uint64(0)
	}
	set := x.Match(dst, scratch, &q)
	var out []uint32
	for _, n := range numbers(set) {
		out = append(out, x.Campaign(n).GetId())
	}
	return out
}

func TestEmpty(t *testing.T) {
	x := build(t)
	q := Request{Exchange: 1, Sizes: []Size{banner}, Segments: []uint32{1}, Categories: []string{"IAB1"}}
	if x.Len() != 0 || x.Words() != 0 || x.HasSupply(1, q.Sizes) {
		t.Fatalf("len %d, words %d", x.Len(), x.Words())
	}
	set := x.Match(nil, nil, &q)
	x.FilterDomains(set, "a.example")
	if set.Count() != 0 || set.Next(0) != -1 || set.Has(0) {
		t.Fatal("an empty index matched")
	}
}

func TestWordBoundaries(t *testing.T) {
	for _, n := range []int{1, 63, 64, 65, 127, 128, 129} {
		var campaigns []*dspv1.Campaign
		for i := range n {
			campaigns = append(campaigns, campaign(uint32(i+1), nil))
		}
		x := build(t, campaigns...)
		got := ids(x, Request{Exchange: 1, Sizes: []Size{banner}})
		if x.Words() != (n+63)/64 || len(got) != n || got[n-1] != uint32(n) {
			t.Errorf("%d campaigns: %d words, %d matches", n, x.Words(), len(got))
		}
	}
}

func TestEmptyRequestFields(t *testing.T) {
	limited := []*dspv1.Targeting{
		{ExchangeIds: []uint32{1}},
		{Regions: []string{"MOW", ""}},
		{DeviceTypes: []uint32{2, 0}},
		{Os: []string{"iOS", ""}},
		{Languages: []string{"ru", ""}},
		{IabCategories: []string{"IAB1", ""}},
		{SegmentsAny: []uint32{5}},
	}
	campaigns := []*dspv1.Campaign{campaign(100, nil)}
	for i, g := range limited {
		campaigns = append(campaigns, campaign(uint32(i+1), g))
	}
	x := build(t, campaigns...)
	// Empty values in a list do not make an absent field match it.
	for _, q := range []Request{
		{Sizes: []Size{banner}},
		{Sizes: []Size{banner}, Categories: []string{""}},
	} {
		if got := ids(x, q); !slices.Equal(got, []uint32{100}) {
			t.Errorf("%+v: got %v, want only the unrestricted campaign", q, got)
		}
	}
	if got := ids(x, Request{}); got != nil {
		t.Errorf("a request without a size matched %v", got)
	}
}

func TestCaseAndSubdomains(t *testing.T) {
	x := build(t,
		campaign(1, &dspv1.Targeting{Os: []string{"iOS"}, Languages: []string{"RU"}, DomainsAllow: []string{"News.Example", "пример.РФ"}}),
		campaign(2, &dspv1.Targeting{DomainsDeny: []string{"News.Example"}}),
		campaign(3, &dspv1.Targeting{Regions: []string{"MOW"}, IabCategories: []string{"IAB1"}}),
		campaign(4, &dspv1.Targeting{DomainsAllow: []string{""}}),
	)
	q := Request{Sizes: []Size{banner}, OS: "IOS", Language: "ru", Region: "mow", Categories: []string{"iab1"}}
	// Region and category are compared exactly.
	if got := ids(x, q); !slices.Equal(got, []uint32{1, 2, 4}) {
		t.Fatalf("got %v", got)
	}
	long := strings.Repeat("A", 1000)
	for domain, want := range map[string][]int{
		"news.EXAMPLE":   {0},
		"ПРИМЕР.рф":      {0, 1},
		"m.news.example": {1},
		"example":        {1},
		"":               {1},
		long:             {1},
	} {
		set := x.Match(make(Set, x.Words()), make(Set, x.Words()), &q)
		x.FilterDomains(set, domain)
		if got := numbers(set); !slices.Equal(got, want) {
			t.Errorf("domain %.20q: got %v, want %v", domain, got, want)
		}
	}
}

func TestHourOfWeek(t *testing.T) {
	zoned := func(id uint32, zone string, hours ...uint32) *dspv1.Campaign {
		c := campaign(id, &dspv1.Targeting{Hours: hours})
		c.Timezone = zone
		return c
	}
	x := build(t,
		zoned(1, "UTC", 0),
		zoned(2, "UTC", 167),
		zoned(3, "Asia/Kolkata", 0),        // UTC+5:30
		zoned(4, "Europe/Moscow", 2),       // UTC+3
		zoned(5, "UTC", 168, 1<<31),        // no such hour
		zoned(6, "America/New_York", 6*24), // Sunday 00:00
		zoned(7, "Asia/Kolkata", 167),
	)
	// 2030-01-07 is a Monday.
	monday := time.Date(2030, 1, 7, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		at   time.Time
		want []uint32
	}{
		{monday, []uint32{1}},
		{monday.Add(-time.Second), []uint32{2, 4}}, // 02:59 in Moscow
		{monday.Add(-5*time.Hour - 30*time.Minute), []uint32{3}},
		{monday.Add(-5*time.Hour - 30*time.Minute - time.Second), []uint32{7}},
		{monday.Add(-time.Hour), []uint32{2, 4}},
		{monday.Add(-19 * time.Hour), []uint32{6}},
	} {
		if got := ids(x, Request{Sizes: []Size{banner}, Time: c.at}); !slices.Equal(got, c.want) {
			t.Errorf("%v: got %v, want %v", c.at, got, c.want)
		}
	}
}

func TestSegments(t *testing.T) {
	// 128 campaigns: a segment of one campaign is a list, of two a bitmap.
	var campaigns []*dspv1.Campaign
	for i := range 128 {
		campaigns = append(campaigns, campaign(uint32(i), nil))
	}
	campaigns[0].Targeting = &dspv1.Targeting{SegmentsAny: []uint32{1, 1}}
	campaigns[70].Targeting = &dspv1.Targeting{SegmentsAny: []uint32{2}, SegmentsNone: []uint32{3}}
	campaigns[71].Targeting = &dspv1.Targeting{SegmentsAny: []uint32{2}}
	campaigns[72].Targeting = &dspv1.Targeting{SegmentsNone: []uint32{4, 2}}
	campaigns[73].Targeting = &dspv1.Targeting{SegmentsNone: []uint32{4}}
	campaigns[74].Targeting = &dspv1.Targeting{SegmentsAny: []uint32{5}, SegmentsNone: []uint32{5}}
	x := build(t, campaigns...)
	if x.segmentAny[1].dense != nil || x.segmentAny[2].dense == nil ||
		x.segmentNot[3].dense != nil || x.segmentNot[4].dense == nil {
		t.Fatal("wrong forms of the segment maps")
	}
	for _, c := range []struct {
		user         []uint32
		with, absent []uint32
	}{
		{nil, []uint32{1, 72, 73}, []uint32{0, 70, 71, 74}},
		{[]uint32{1}, []uint32{0, 72, 73}, []uint32{70, 71}},
		{[]uint32{2, 2}, []uint32{70, 71, 73}, []uint32{0, 72}},
		{[]uint32{2, 3}, []uint32{71, 72 + 1}, []uint32{70, 72}},
		{[]uint32{4}, []uint32{1}, []uint32{72, 73}},
		{[]uint32{5, 99}, []uint32{1}, []uint32{74}},
	} {
		got := ids(x, Request{Sizes: []Size{banner}, Segments: c.user})
		for _, id := range c.with {
			if !slices.Contains(got, id) {
				t.Errorf("user %v: campaign %d is missing", c.user, id)
			}
		}
		for _, id := range c.absent {
			if slices.Contains(got, id) {
				t.Errorf("user %v: campaign %d must not match", c.user, id)
			}
		}
	}
}

func TestSkippedCampaigns(t *testing.T) {
	bad := func(id uint32, change func(*dspv1.Campaign)) *dspv1.Campaign {
		c := campaign(id, nil)
		change(c)
		return c
	}
	x, skipped := Build([]*dspv1.Campaign{
		bad(1, func(c *dspv1.Campaign) { c.Timezone = "Mars/Olympus" }),
		bad(2, func(c *dspv1.Campaign) { c.Timezone = "" }),
		bad(3, func(c *dspv1.Campaign) { c.Timezone = "Mars/Olympus" }),
		bad(4, func(c *dspv1.Campaign) { c.MaxBidMicros = 0 }),
		bad(5, func(c *dspv1.Campaign) { c.GoalPriceMicros = -1 }),
		bad(6, func(c *dspv1.Campaign) { c.Creatives = nil }),
		bad(7, func(c *dspv1.Campaign) { c.Goal = dspv1.Goal_GOAL_UNSPECIFIED }),
		bad(8, func(c *dspv1.Campaign) { c.Goal = 99 }),
		campaign(9, nil),
		campaign(9, nil),
		campaign(1, nil), // the earlier campaign with this id was not accepted
		bad(10, func(c *dspv1.Campaign) { c.Active = false }),
	})
	want := map[Reason]int{
		UnknownTimezone: 3, BadMaxBid: 1, BadGoalPrice: 1, NoCreatives: 1, UnknownGoal: 2, DuplicateID: 1,
	}
	for reason, n := range want {
		if skipped[reason] != n {
			t.Errorf("%s: %d, want %d", reason, skipped[reason], n)
		}
	}
	if len(skipped) != len(want) {
		t.Errorf("skipped %v", skipped)
	}
	if got := ids(x, Request{Sizes: []Size{banner}}); !slices.Equal(got, []uint32{9, 1, 10}) {
		t.Errorf("the rest must keep working: %v", got)
	}
}

func TestSet(t *testing.T) {
	s := Set{1<<0 | 1<<63, 0, 1 << 5}
	if got := numbers(s); !slices.Equal(got, []int{0, 63, 133}) {
		t.Fatalf("got %v", got)
	}
	if s.Count() != 3 || s.Next(-5) != 0 || s.Next(64) != 133 || s.Next(134) != -1 || s.Next(1000) != -1 {
		t.Fatal("Count or Next")
	}
	if !s.Has(63) || s.Has(62) || s.Has(-1) || s.Has(192) {
		t.Fatal("Has")
	}
}

func TestSearchDoesNotAllocate(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	s := shape{restrict: 0.25, regions: 12, cats: 12, segments: 300}
	x, _ := Build(randomCampaigns(r, 1000, s))
	q := Request{
		Exchange: 1, Sizes: testSizes, Region: "R1", DeviceType: 2, OS: "WINDOWS", Language: "RU",
		Categories: []string{"IAB1", "IAB2"}, Segments: []uint32{1, 100, 101},
		Time: time.Date(2030, 1, 7, 12, 0, 0, 0, time.UTC),
	}
	dst, scratch := make(Set, x.Words()), make(Set, x.Words())
	allocs := testing.AllocsPerRun(100, func() {
		x.HasSupply(q.Exchange, q.Sizes)
		set := x.Match(dst, scratch, &q)
		x.FilterDomains(set, "SITE1.Example")
	})
	if allocs != 0 {
		t.Fatalf("%v allocations per search", allocs)
	}
}
