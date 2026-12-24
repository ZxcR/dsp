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
		if float64(m.CompetitorBid(5, seq)) < math.Exp(mu) {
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

// The value of an impression at the average CTR has the median of
// campaign_value_cpm for every goal.
func TestGoalPrices(t *testing.T) {
	m := model(t)
	tr := traffic(t)
	for _, v := range []int64{1, 14000, 123456} {
		cpm := float64(m.GoalPriceCPM(v)) / 1000
		cpc := tr.BaseCTR * float64(m.GoalPriceCPC(v))
		cpa := tr.BaseCTR * tr.BaseCVR * float64(m.GoalPriceCPA(v))
		for _, got := range []float64{cpm, cpc, cpa} {
			if math.Abs(got-float64(v)) > 0.5 {
				t.Errorf("value %d gives %v %v %v", v, cpm, cpc, cpa)
			}
		}
	}
}
