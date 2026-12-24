package campaigns

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	_ "time/tzdata" // the test does not depend on the machine

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/lab/internal/choices"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/pool"
	"dsp-lab/lab/internal/settings"
)

type world struct {
	run  *settings.Run
	m    *market.Model
	set  *Set
	snap *dspv1.Snapshot
}

func build(t *testing.T, count int, sets ...string) world {
	t.Helper()
	files, err := settings.Load("../../../configs", "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	run, err := files.Resolve("", sets)
	if err != nil {
		t.Fatal(err)
	}
	m, err := market.New(run.Traffic, count)
	if err != nil {
		t.Fatal(err)
	}
	set, err := Generate(m, run.Exchanges, count, run.Keys.Seed.Advertisers, run.Keys.GlobalMaxBidMicros)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := set.Snapshot(SnapshotOptions{CreatedMs: 1000})
	if err != nil {
		t.Fatal(err)
	}
	return world{run, m, set, snap}
}

// The known date of decision 011, item 10: hour 0 is Monday 00:00 of the client.
func TestHourOfWeek(t *testing.T) {
	moscow, err := time.LoadLocation("Europe/Moscow")
	if err != nil {
		t.Fatal(err)
	}
	kolkata, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		at   string
		loc  *time.Location
		want int
	}{
		{"2030-01-07T00:00:00+03:00", moscow, 0},   // Monday
		{"2030-01-06T23:59:59+03:00", moscow, 167}, // Sunday
		{"2030-01-06T21:00:00Z", moscow, 0},        // Sunday in UTC, Monday of the client
		{"2030-01-01T12:00:00Z", moscow, 24 + 15},  // Tuesday, the start of a run
		{"2030-01-06T18:30:00Z", kolkata, 0},       // half an hour off
		{"2030-01-06T18:29:00Z", kolkata, 167},
	} {
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := HourOfWeek(at, tc.loc); got != tc.want {
			t.Errorf("%s in %s: hour %d, want %d", tc.at, tc.loc, got, tc.want)
		}
	}
}

// visit is what the naive check reads of a request body.
type visit struct {
	Imp []struct {
		Banner *struct{ W, H uint32 }
	}
	Site struct {
		Domain string
		Cat    []string
	}
	Device struct {
		Geo        struct{ Region string }
		DeviceType uint32
		OS         string
		Language   string
	}
}

// matches is the naive check of TZ 6.1 "Index", campaign by campaign. It does
// not use the code of the package: an empty list means no limit, inside a list
// "or", between lists "and".
func matches(c *dspv1.Campaign, q *visit, exchange uint32, local time.Time) bool {
	banner := q.Imp[0].Banner
	if !c.Active || banner == nil {
		return false
	}
	if !slices.ContainsFunc(c.Creatives, func(x *dspv1.Creative) bool { return x.Width == banner.W && x.Height == banner.H }) {
		return false
	}
	t := c.Targeting
	one := func(list []string, v string) bool { return len(list) == 0 || slices.Contains(list, v) }
	fold := func(list []string, v string) bool {
		return slices.ContainsFunc(list, func(s string) bool { return strings.EqualFold(s, v) })
	}
	// 0 is Monday 00:00.
	hour := uint32((int(local.Weekday())+6)%7*24 + local.Hour())
	return one(t.Regions, q.Device.Geo.Region) &&
		(len(t.DeviceTypes) == 0 || slices.Contains(t.DeviceTypes, q.Device.DeviceType)) &&
		(len(t.Os) == 0 || fold(t.Os, q.Device.OS)) &&
		(len(t.Languages) == 0 || fold(t.Languages, q.Device.Language)) &&
		(len(t.IabCategories) == 0 || slices.ContainsFunc(q.Site.Cat, func(s string) bool { return slices.Contains(t.IabCategories, s) })) &&
		(len(t.ExchangeIds) == 0 || slices.Contains(t.ExchangeIds, exchange)) &&
		(len(t.Hours) == 0 || slices.Contains(t.Hours, hour)) &&
		(len(t.DomainsAllow) == 0 || fold(t.DomainsAllow, q.Site.Domain)) &&
		!fold(t.DomainsDeny, q.Site.Domain)
}

// TZ 7.2: a suitable request finds 250-350 campaigns of 50 000 on average, an
// unsuitable one finds none.
func TestMatchingCampaigns(t *testing.T) {
	w := build(t, 50_000)
	p, err := pool.Build(w.m, w.run.Exchanges, pool.Options{
		Size: 3000, Advertisers: w.set.Advertisers, TmaxMs: w.run.Keys.TmaxDefaultMs,
	})
	if err != nil {
		t.Fatal(err)
	}
	locations := map[string]*time.Location{}
	zones := make([]*time.Location, len(w.snap.Campaigns))
	for i, c := range w.snap.Campaigns {
		loc := locations[c.Timezone]
		if loc == nil {
			if loc, err = time.LoadLocation(c.Timezone); err != nil {
				t.Fatal(err)
			}
			locations[c.Timezone] = loc
		}
		zones[i] = loc
	}

	// count returns the matches of up to limit suitable requests at the moment
	// given for each of them.
	count := func(limit int, at func(*rand.Rand) time.Time) []int {
		r := rand.New(rand.NewPCG(1, 2))
		var out []int
		var body []byte
		unsuitable := 0
		for i := 0; i < p.Len() && len(out) < limit; i++ {
			e := p.Entry(i)
			if !e.Suitable && unsuitable >= 100 {
				continue
			}
			body = p.Append(body[:0], i, uint64(i), 1_900_000_000_000)
			var q visit
			if err := json.Unmarshal(body, &q); err != nil {
				t.Fatal(err)
			}
			moment := at(r)
			local := map[*time.Location]time.Time{}
			for _, loc := range locations {
				local[loc] = moment.In(loc)
			}
			n := 0
			for k, c := range w.snap.Campaigns {
				if matches(c, &q, p.Exchange(i).ID, local[zones[k]]) {
					n++
				}
			}
			if !e.Suitable {
				unsuitable++
				if n != 0 {
					t.Fatalf("an unsuitable request matches %d campaigns: %s", n, body)
				}
				continue
			}
			out = append(out, n)
		}
		return out
	}
	stats := func(name string, ns []int) float64 {
		slices.Sort(ns)
		sum, squares := 0.0, 0.0
		for _, n := range ns {
			sum, squares = sum+float64(n), squares+float64(n)*float64(n)
		}
		mean := sum / float64(len(ns))
		t.Logf("%s: mean %.1f, deviation %.1f, min %d, p5 %d, median %d, p95 %d, max %d over %d requests",
			name, mean, math.Sqrt(squares/float64(len(ns))-mean*mean), ns[0], ns[len(ns)/20], ns[len(ns)/2],
			ns[len(ns)*19/20], ns[len(ns)-1], len(ns))
		return mean
	}

	// A run starts at 12:00 of 1 January 2030 plus a number of weeks (TZ 7.3).
	start := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	noon := stats("start of a run, Tuesday 12:00 UTC", count(500, func(*rand.Rand) time.Time { return start }))
	// And over a whole week, hours by day_curve.
	curve := w.m.DayCurve()
	week := stats("a week, hours by day_curve", count(700, func(r *rand.Rand) time.Time {
		u, hour := r.Float64(), 0
		for sum := curve[0]; sum < u && hour < 23; sum += curve[hour] {
			hour++
		}
		return start.Truncate(24*time.Hour).AddDate(0, 0, r.IntN(7)).Add(time.Duration(hour) * time.Hour)
	}))
	for _, mean := range []float64{noon, week} {
		if mean < 250 || mean > 350 {
			t.Errorf("mean of matching campaigns %.1f, want 250-350", mean)
		}
	}
}

func TestCampaigns(t *testing.T) {
	w := build(t, 50_000)
	tr := w.run.Traffic
	limit := w.run.Keys.GlobalMaxBidMicros
	values := map[dspv1.Goal][]float64{}
	creativeIDs := map[uint32]bool{}
	var hours, weekend int
	for i, c := range w.snap.Campaigns {
		var value float64
		switch c.Goal {
		case dspv1.Goal_GOAL_CPM:
			value = float64(c.GoalPriceMicros) / 1000
		case dspv1.Goal_GOAL_CPC:
			value = tr.BaseCTR * float64(c.GoalPriceMicros)
		case dspv1.Goal_GOAL_CPA:
			value = tr.BaseCTR * tr.BaseCVR * float64(c.GoalPriceMicros)
		default:
			t.Fatalf("goal %v", c.Goal)
		}
		values[c.Goal] = append(values[c.Goal], value)
		if c.Id != uint32(i+1) || c.AdvertiserId == 0 || int(c.AdvertiserId) > w.set.Advertisers ||
			c.Timezone != w.set.Timezone(c.AdvertiserId) || c.Version != 1 || c.MaxBidMicros != bid(t, w.m, c.Id, limit) ||
			!c.Active || c.DailyBudgetMicros != choices.NoBudgetMicros || c.TotalBudgetMicros != 0 ||
			c.EndsMs != 0 || c.FreqCount != 0 || len(c.Creatives) == 0 ||
			len(c.Targeting.SegmentsAny)+len(c.Targeting.SegmentsNone) != 0 {
			t.Fatalf("campaign %v", c)
		}
		for _, x := range c.Creatives {
			if creativeIDs[x.Id] || x.Adomain != market.AdvertiserDomain(c.AdvertiserId) {
				t.Fatalf("creative %v", x)
			}
			creativeIDs[x.Id] = true
		}
		if h := c.Targeting.Hours; len(h) > 0 {
			hours++
			if slices.Max(h) > 167 {
				t.Fatalf("hours %v", h)
			}
			if h[0] >= 5*24 { // Saturday and Sunday only
				weekend++
			}
		}
	}
	if hours == 0 || weekend == 0 {
		t.Errorf("%d campaigns with hours, %d of the weekend", hours, weekend)
	}
	if len(values) != 3 {
		t.Fatalf("goals %d", len(values))
	}
	for goal, v := range values {
		slices.Sort(v)
		median := v[len(v)/2] / 1000 // CPM
		t.Logf("%v: %d campaigns, median value %.3f CPM", goal, len(v), median)
		if math.Abs(median/tr.CampaignValueCPM.Median-1) > 0.03 {
			t.Errorf("%v: median value %.3f, want %v", goal, median, tr.CampaignValueCPM.Median)
		}
	}
}

// bid is min(5 * value, limit).
func bid(t *testing.T, m *market.Model, campaign uint32, limit int64) int64 {
	t.Helper()
	value, err := m.CampaignValue(campaign)
	if err != nil {
		t.Fatal(err)
	}
	return min(5*value, limit)
}

func TestMaxBidLimit(t *testing.T) {
	w := build(t, 2000)
	const limit = 60_000 // between 5 values of campaigns
	set, err := Generate(w.m, w.run.Exchanges, 2000, 10, limit)
	if err != nil {
		t.Fatal(err)
	}
	capped := 0
	for _, c := range set.Campaigns {
		if c.MaxBidMicros != bid(t, w.m, c.Id, limit) {
			t.Fatalf("campaign %d: max_bid %d", c.Id, c.MaxBidMicros)
		}
		if c.MaxBidMicros == limit {
			capped++
		}
	}
	if capped == 0 || capped == len(set.Campaigns) {
		t.Errorf("%d of %d are capped", capped, len(set.Campaigns))
	}
	if maxBid(math.MaxInt64/2, limit) != limit {
		t.Error("max_bid of a huge value overflows")
	}
}

func TestSnapshotOptions(t *testing.T) {
	w := build(t, 2000)
	active := func(n int) map[uint32]bool {
		snap, err := w.set.Snapshot(SnapshotOptions{
			CreatedMs: 5, Version: 9, Active: n, Pacing: PacingEven,
			DailyBudget: func(id uint32) int64 { return int64(id) * 10 },
		})
		if err != nil {
			t.Fatal(err)
		}
		out := map[uint32]bool{}
		for _, c := range snap.Campaigns {
			if c.Active {
				out[c.Id] = true
			}
			if c.DailyBudgetMicros != int64(c.Id)*10 || c.PacingAsap || snap.Version != 9 || snap.CreatedMs != 5 {
				t.Fatalf("%v", c)
			}
		}
		return out
	}
	few, more := active(200), active(500)
	if len(few) != 200 || len(more) != 500 || len(active(0)) != 2000 {
		t.Fatalf("active: %d, %d", len(few), len(more))
	}
	for id := range few {
		if !more[id] {
			t.Fatalf("campaign %d of the smaller set is not in the larger", id)
		}
	}
	// The set itself is not changed.
	if w.set.Campaigns[0].Active || w.set.Campaigns[0].DailyBudgetMicros != 0 {
		t.Error("Snapshot changed the campaigns")
	}
	if _, err := w.set.Snapshot(SnapshotOptions{Active: 2001}); err == nil {
		t.Error("more active campaigns than there are")
	}
	again := build(t, 2000)
	other := build(t, 2000, "market.seed=2")
	if !proto.Equal(w.snap, again.snap) || proto.Equal(w.snap, other.snap) {
		t.Error("the campaigns must follow the seed")
	}
}
