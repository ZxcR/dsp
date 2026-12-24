package market

import (
	"math"
	"testing"

	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
)

const campaigns = 50_000

func traffic(t *testing.T, sets ...string) settings.Traffic {
	t.Helper()
	files, err := settings.Load("../../../configs", "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	run, err := files.Resolve("", sets)
	if err != nil {
		t.Fatal(err)
	}
	return run.Traffic
}

func model(t *testing.T, sets ...string) *Model {
	t.Helper()
	m, err := New(traffic(t, sets...), campaigns)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func logit(p float64) float64 { return math.Log(p / (1 - p)) }

// A field adds the same to the logit whatever the other fields are, and its
// values spread as ctr_effects says.
func TestEffectsOfFields(t *testing.T) {
	m, again, other := model(t), model(t), model(t, "market.seed=2")
	a := Attrs{Domain: 3, Region: 1, Size: 0, Device: 2}
	if m.CTR(a, 7, 12, 1) != again.CTR(a, 7, 12, 1) || m.CTR(a, 7, 12, 1) == other.CTR(a, 7, 12, 1) {
		t.Error("one seed must give one CTR, another seed another")
	}
	add := func(base Attrs, campaign uint32, hour int) float64 {
		with := base
		with.Domain = 100
		return logit(m.CTR(with, campaign, hour, 5)) - logit(m.CTR(base, campaign, hour, 5))
	}
	b := Attrs{Domain: 3, Region: 9, Size: 1, Device: 4}
	if d := add(a, 7, 12) - add(b, 900, 3); math.Abs(d) > 1e-9 {
		t.Errorf("the effect of the domain depends on other fields: %v", d)
	}

	tr := traffic(t)
	spread := func(n int, ctr func(i int) float64) float64 {
		sum, squares := 0.0, 0.0
		for i := range n {
			x := logit(ctr(i))
			sum, squares = sum+x, squares+x*x
		}
		return math.Sqrt(squares/float64(n) - (sum/float64(n))*(sum/float64(n)))
	}
	for _, tc := range []struct {
		field    string
		got      float64
		want     float64
		relative float64
	}{
		{"domain", spread(tr.Domains, func(i int) float64 {
			with := a
			with.Domain = uint32(i)
			return m.CTR(with, 7, 12, 5)
		}), tr.CTREffects.Domain, 0.03},
		{"region", spread(tr.Regions, func(i int) float64 {
			with := a
			with.Region = uint16(i)
			return m.CTR(with, 7, 12, 5)
		}), tr.CTREffects.Region, 0.3},
		// The hidden noise differs from request to request.
		{"noise", spread(20000, func(i int) float64 { return m.CTR(a, 7, 12, uint64(i)) }), tr.HiddenNoise, 0.03},
		// A campaign adds its own effect and that of its category.
		{"campaign", spread(20000, func(i int) float64 { return m.CTR(a, uint32(i+1), 12, 5) }),
			math.Hypot(tr.CTREffects.Campaign, tr.CTREffects.CampaignCategory), 0.15},
	} {
		if math.Abs(tc.got/tc.want-1) > tc.relative {
			t.Errorf("spread of %s is %.3f, want %.3f", tc.field, tc.got, tc.want)
		}
	}
}

func TestCompetitorFloorAndOutcome(t *testing.T) {
	m := model(t)
	tr := traffic(t)
	const n = 200_000
	mu, sigma := m.Competitor(5)
	below := 0
	for seq := range uint64(n) {
		bid, err := m.CompetitorBid(5, seq)
		if err != nil {
			t.Fatal(err)
		}
		if float64(bid) < math.Exp(mu) {
			below++
		}
	}
	if math.Abs(float64(below)/n-0.5) > 0.005 || sigma != tr.CompetitorCPM.Sigma {
		t.Errorf("median of the competitor: %d of %d below, sigma %v", below, n, sigma)
	}
	// Every domain has its own median.
	if other, _ := m.Competitor(6); other == mu {
		t.Error("two domains with one median")
	}

	r := rng.New("test")
	floors := 0
	for range n {
		cpm, micros, err := m.Floor(&r)
		if err != nil || micros <= 0 {
			t.Fatal(cpm, micros, err)
		}
		if micros < int64(tr.FloorCPM.Median*1000) {
			floors++
		}
	}
	if math.Abs(float64(floors)/n-0.5) > 0.005 {
		t.Errorf("floors below the median: %d", floors)
	}

	rendered, clicked := 0, 0
	ctr := 0.0
	a := Attrs{Device: 2}
	for seq := range uint64(n) {
		o := m.Outcome(a, 7, 12, seq)
		if o != m.Outcome(a, 7, 12, seq) {
			t.Fatal("the outcome of one auction differs")
		}
		if (o.Clicked && !o.Rendered) || (o.Converted && !o.Clicked) || o.RenderDelay <= 0 || o.ClickDelay <= 0 {
			t.Fatalf("outcome %+v", o)
		}
		if o.Rendered {
			rendered++
			ctr += o.CTR
		}
		if o.Clicked {
			clicked++
		}
	}
	if math.Abs(float64(rendered)/n-tr.RenderShare) > 0.004 {
		t.Errorf("render share %v", float64(rendered)/n)
	}
	if math.Abs(float64(clicked)-ctr) > 4*math.Sqrt(ctr) {
		t.Errorf("clicks %d, expected %.0f", clicked, ctr)
	}
}

// Every field of ctr_effects changes the CTR, by as much as its sigma says:
// twice the sigma, twice the difference of the logits; no sigma, no difference.
func TestEveryFieldAddsToCTR(t *testing.T) {
	base := Attrs{Domain: 3, Region: 1, Size: 0, Device: 2}
	// Two campaigns of one category and two of different categories.
	category := model(t).CampaignCategory(1)
	var alike, unlike uint32
	for id := uint32(2); alike == 0 || unlike == 0; id++ {
		if c := model(t).CampaignCategory(id); c == category && alike == 0 {
			alike = id
		} else if c != category && unlike == 0 {
			unlike = id
		}
	}
	type point struct {
		a        Attrs
		campaign uint32
		hour     int
	}
	with := func(change func(p *point)) point {
		p := point{base, 1, 12}
		change(&p)
		return p
	}
	for _, tc := range []struct {
		field string
		other point
		zero  []string // other fields that the change of the point touches
	}{
		{"domain", with(func(p *point) { p.a.Domain = 100 }), nil},
		{"region", with(func(p *point) { p.a.Region = 7 }), nil},
		{"size", with(func(p *point) { p.a.Size = 1 }), nil},
		{"device", with(func(p *point) { p.a.Device = 4 }), nil},
		{"hour_of_day", with(func(p *point) { p.hour = 3 }), nil},
		{"campaign", with(func(p *point) { p.campaign = alike }), nil},
		{"campaign_category", with(func(p *point) { p.campaign = unlike }), []string{"campaign"}},
	} {
		difference := func(sigma string) float64 {
			var sets []string
			for _, z := range tc.zero {
				sets = append(sets, "market.ctr_effects."+z+"=0")
			}
			if sigma != "" {
				sets = append(sets, "market.ctr_effects."+tc.field+"="+sigma)
			}
			m := model(t, sets...)
			from := with(func(*point) {})
			return logit(m.CTR(tc.other.a, tc.other.campaign, tc.other.hour, 5)) -
				logit(m.CTR(from.a, from.campaign, from.hour, 5))
		}
		one, two := difference("1"), difference("2")
		if math.Abs(one) < 0.01 || math.Abs(two-2*one) > 1e-9 {
			t.Errorf("%s: differences %v with sigma 1 and %v with sigma 2", tc.field, one, two)
		}
		if none := difference("0"); math.Abs(none) > 1e-9 {
			t.Errorf("%s: difference %v without sigma", tc.field, none)
		}
		// The settings of the repository give the field a weight of its own.
		if got := difference(""); math.Abs(got) < 0.001 {
			t.Errorf("%s: no difference with traffic.yaml", tc.field)
		}
	}
}

// Money from floating point is refused, not wrapped around.
func TestMoneyOutOfRange(t *testing.T) {
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1, 1 << 63, 1e30} {
		if got, err := toMicros(v); err == nil {
			t.Errorf("%v gives %d", v, got)
		}
	}
	for v, want := range map[float64]int64{0: 0, 2.5: 3, 1 << 62: 1 << 62} {
		if got, err := toMicros(v); err != nil || got != want {
			t.Errorf("%v gives %d, %v", v, got, err)
		}
	}
	// Settings that were not checked: every way to money refuses them.
	tr := traffic(t)
	tr.CampaignValueCPM.Median, tr.CompetitorCPM.Median, tr.BaseCTR = 1e30, 1e30, 1e-17
	m, err := New(tr, 10)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := m.CampaignValue(1); err == nil {
		t.Error("value", v)
	}
	if v, err := m.CompetitorBid(1, 1); err == nil {
		t.Error("competitor", v)
	}
	for name, price := range map[string]func(int64) (int64, error){
		"cpm": m.GoalPriceCPM, "cpc": m.GoalPriceCPC, "cpa": m.GoalPriceCPA,
	} {
		if v, err := price(math.MaxInt64 / 100); err == nil {
			t.Error(name, v)
		}
	}
}

// The value of an impression at the average CTR has the median of
// campaign_value_cpm for every goal.
func TestGoalPrices(t *testing.T) {
	m := model(t)
	tr := traffic(t)
	for _, v := range []int64{1, 14000, 123456} {
		price := func(f func(int64) (int64, error)) float64 {
			p, err := f(v)
			if err != nil {
				t.Fatal(err)
			}
			return float64(p)
		}
		cpm := price(m.GoalPriceCPM) / 1000
		cpc := tr.BaseCTR * price(m.GoalPriceCPC)
		cpa := tr.BaseCTR * tr.BaseCVR * price(m.GoalPriceCPA)
		for _, got := range []float64{cpm, cpc, cpa} {
			if math.Abs(got-float64(v)) > 0.5 {
				t.Errorf("value %d gives %v %v %v", v, cpm, cpc, cpa)
			}
		}
	}
}
