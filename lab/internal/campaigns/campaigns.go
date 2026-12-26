// Package campaigns makes the advertisers and campaigns of a run and the
// messages of their import into control (TZ 7.2, 7.3). Money here is whole micro-units only.
package campaigns

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/lab/internal/choices"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
)

// timezoneSeed, not the seed of the traffic, gives the timezone of an
// advertiser: control keeps advertisers between runs and refuses a campaign in
// another timezone (decision 021). It is the seed of traffic.yaml.
const timezoneSeed = 1

// startsMs is the start of every campaign, 1 January 2020 UTC: before any
// business day of a run and before the clock of a stand without one.
const startsMs = 1_577_836_800_000

// creativesPerCampaign spaces the numbers of creatives: campaign*10 + k.
const creativesPerCampaign = 10

// Set is the advertisers 1..Advertisers and campaigns 1..len(Campaigns) of a
// seed. Campaigns have no budgets and no active flag yet: Messages sets them.
// Do not change them.
type Set struct {
	seed        uint64
	Advertisers int
	Campaigns   []*dspv1.Campaign
}

// Timezone is the timezone of an advertiser; its campaigns use the same.
func (s *Set) Timezone(advertiser uint32) string {
	r := rng.New(rng.Timezone, timezoneSeed, uint64(advertiser))
	return choices.Timezones[r.IntN(len(choices.Timezones))]
}

// Generate makes the campaigns of the market m. advertisers above the number of
// campaigns is cut to it.
func Generate(m *market.Model, exchanges []settings.Exchange, count, advertisers int, maxBidLimit int64) (*Set, error) {
	if count <= 0 || advertisers <= 0 || count > 100_000_000 {
		return nil, errors.New("campaigns: want a number of campaigns and of advertisers above zero")
	}
	s := &Set{seed: m.Seed(), Advertisers: min(advertisers, count), Campaigns: make([]*dspv1.Campaign, count)}
	var exchangeIDs []uint32
	for _, e := range exchanges {
		if e.Enabled {
			exchangeIDs = append(exchangeIDs, e.ID)
		}
	}
	for i := range count {
		id := uint32(i + 1)
		advertiser := uint32(1 + i%s.Advertisers)
		r := rng.New(rng.Campaign, s.seed, uint64(id))
		c := &dspv1.Campaign{
			Id: id, AdvertiserId: advertiser, Version: 1,
			Timezone: s.Timezone(advertiser),
		}

		value, err := m.CampaignValue(id)
		if err != nil {
			return nil, fmt.Errorf("campaigns: value of %d: %w", id, err)
		}
		switch p := r.IntN(100); {
		case p < choices.GoalCPMPercent:
			c.Goal = dspv1.Goal_GOAL_CPM
			c.GoalPriceMicros, err = m.GoalPriceCPM(value)
		case p < choices.GoalCPMPercent+choices.GoalCPCPercent:
			c.Goal = dspv1.Goal_GOAL_CPC
			c.GoalPriceMicros, err = m.GoalPriceCPC(value)
		default:
			c.Goal = dspv1.Goal_GOAL_CPA
			c.GoalPriceMicros, err = m.GoalPriceCPA(value)
		}
		if err != nil {
			return nil, fmt.Errorf("campaigns: goal price of %d: %w", id, err)
		}
		c.MaxBidMicros = maxBid(value, maxBidLimit)

		c.Creatives = creatives(m, &r, id, advertiser)
		c.Targeting = targeting(m, &r, exchangeIDs)
		s.Campaigns[i] = c
	}
	return s, nil
}

// maxBid is min(value * MaxBidValueFactor, limit) without overflow.
func maxBid(value, limit int64) int64 {
	if value > limit/choices.MaxBidValueFactor {
		return limit
	}
	return value * choices.MaxBidValueFactor
}

func creatives(m *market.Model, r *rng.R, campaign, advertiser uint32) []*dspv1.Creative {
	n := 3
	switch p := r.IntN(100); {
	case p < choices.OneCreativePercent:
		n = 1
	case p < choices.OneCreativePercent+choices.TwoCreativesPercent:
		n = 2
	}
	// Sizes differ and follow the shares of the traffic. A size that has no
	// share is never drawn, so the number of attempts is limited.
	var picked []int
	for attempt := 0; len(picked) < n && attempt < 100; attempt++ {
		if size := m.PickSize(r); !slices.Contains(picked, size) {
			picked = append(picked, size)
		}
	}
	out := make([]*dspv1.Creative, len(picked))
	domain := market.AdvertiserDomain(advertiser)
	for k, size := range picked {
		id := campaign*creativesPerCampaign + uint32(k)
		s := m.Sizes()[size]
		out[k] = &dspv1.Creative{
			Id: id, Width: uint32(s.Width), Height: uint32(s.Height),
			ImageUrl:      "https://cdn.lab.example/c/" + strconv.Itoa(int(id)) + ".jpg",
			LandingUrl:    "https://" + domain + "/landing/" + strconv.Itoa(int(campaign)),
			Adomain:       domain,
			IabCategories: []string{market.AdvertiserCategory(m.CampaignCategory(campaign))},
		}
		if r.Percent(choices.ErIDPercent) {
			out[k].Erid = "erid-" + strconv.Itoa(int(id))
		}
	}
	return out
}

func targeting(m *market.Model, r *rng.R, exchanges []uint32) *dspv1.Targeting {
	t := &dspv1.Targeting{}
	traffic := m.Traffic()
	if r.Percent(choices.RegionPercent) {
		for _, i := range distinct(r, traffic.Regions, r.Between(choices.RegionsMin, choices.RegionsMax)) {
			t.Regions = append(t.Regions, market.RegionName(uint16(i)))
		}
	}
	if r.Percent(choices.CategoryPct) {
		for _, i := range distinct(r, traffic.Categories, r.Between(choices.CategoriesMin, choices.CategoriesMax)) {
			t.IabCategories = append(t.IabCategories, market.CategoryName(i))
		}
	}
	devices := m.DeviceTypes()
	if r.Percent(choices.DevicePercent) {
		for _, i := range distinct(r, len(devices), r.Between(1, choices.DevicesMax)) {
			t.DeviceTypes = append(t.DeviceTypes, uint32(devices[i]))
		}
	}
	if r.Percent(choices.OSPercent) {
		t.Os = []string{"Windows", "Android", "iOS"}
		drop := r.IntN(len(t.Os))
		t.Os = slices.Delete(t.Os, drop, drop+1)
	}
	if r.Percent(choices.LanguagePct) {
		t.Languages = []string{"ru"}
	}
	if r.Percent(choices.HoursPercent) {
		t.Hours = hours(r)
	}
	if len(exchanges) > 1 && r.Percent(choices.ExchangePct) {
		t.ExchangeIds = []uint32{exchanges[r.IntN(len(exchanges))]}
	}
	switch p := r.IntN(100); {
	case p < choices.AllowPercent:
		t.DomainsAllow = domains(m, r, r.Between(choices.AllowMin, choices.AllowMax))
	case p < choices.AllowPercent+choices.DenyPercent:
		t.DomainsDeny = domains(m, r, r.Between(choices.DenyMin, choices.DenyMax))
	}
	return t
}

// hours is a span of hours on the working days, the weekend or every day, as
// indexes of HourOfWeek.
func hours(r *rng.R) []uint32 {
	firstDay, lastDay := 0, 6
	switch p := r.IntN(100); {
	case p < choices.WeekdaysPct:
		lastDay = 4
	case p < choices.WeekdaysPct+choices.WeekendsPct:
		firstDay = 5
	}
	first := r.Between(choices.HoursFirstMin, choices.HoursFirstMax)
	end := min(first+r.Between(choices.HoursSpanMin, choices.HoursSpanMax), 24)
	var out []uint32
	for day := firstDay; day <= lastDay; day++ {
		for h := first; h < end; h++ {
			out = append(out, uint32(day*24+h))
		}
	}
	return out
}

// distinct draws up to k different numbers of [0, n), in increasing order.
func distinct(r *rng.R, n, k int) []int {
	out := make([]int, 0, k)
	for len(out) < min(k, n) {
		if v := r.IntN(n); !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return out
}

// domains draws domains by their popularity; repeats are dropped.
func domains(m *market.Model, r *rng.R, k int) []string {
	picked := make([]uint32, k)
	for i := range picked {
		picked[i] = m.PickDomain(r)
	}
	slices.Sort(picked)
	picked = slices.Compact(picked)
	out := make([]string, len(picked))
	for i, d := range picked {
		out[i] = m.DomainName(d)
	}
	return out
}

// Pacing is budgets.pacing of a scenario.
type Pacing bool

// The values of Pacing.
const (
	PacingAsap Pacing = false
	PacingEven Pacing = true
)

// Options are what a run changes in the campaigns (TZ 7.3).
type Options struct {
	// Active is how many campaigns are on; 0 means all. The choice is by the
	// seed, and a smaller number is a part of a larger one.
	Active int
	// DailyBudget of a campaign, micro-units; nil means that budgets do not
	// limit: choices.NoBudgetMicros.
	DailyBudget func(campaign uint32) int64
	Pacing      Pacing
}

// Messages are new messages of all campaigns; the set is not changed.
// Campaigns that are off stay among them with active = false. There are no
// segments and no frequency caps at stage 2.
func (s *Set) Messages(o Options) ([]*dspv1.Campaign, error) {
	if o.Active < 0 || o.Active > len(s.Campaigns) {
		return nil, errors.New("campaigns: more active campaigns than there are")
	}
	active := s.activeSet(o.Active)
	out := make([]*dspv1.Campaign, len(s.Campaigns))
	for i, c := range s.Campaigns {
		clone := proto.CloneOf(c)
		clone.Active = active == nil || active[i]
		clone.DailyBudgetMicros = choices.NoBudgetMicros
		if o.DailyBudget != nil {
			clone.DailyBudgetMicros = o.DailyBudget(c.Id)
		}
		clone.PacingAsap = o.Pacing == PacingAsap
		clone.StartsMs = startsMs
		out[i] = clone
	}
	return out, nil
}

// activeSet returns nil when all are active.
func (s *Set) activeSet(n int) []bool {
	if n == 0 || n == len(s.Campaigns) {
		return nil
	}
	type ranked struct {
		rank uint64
		i    int
	}
	order := make([]ranked, len(s.Campaigns))
	for i := range order {
		r := rng.New(rng.Active, s.seed, uint64(i))
		order[i] = ranked{r.Uint64(), i}
	}
	slices.SortFunc(order, func(a, b ranked) int { return cmp.Compare(a.rank, b.rank) })
	out := make([]bool, len(s.Campaigns))
	for _, o := range order[:n] {
		out[o.i] = true
	}
	return out
}
