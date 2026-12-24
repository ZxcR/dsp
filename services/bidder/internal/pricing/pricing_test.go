package pricing

import (
	"math"
	"math/rand/v2"
	"testing"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/services/bidder/internal/model"
)

func TestToMicrosRefusesWhatIsNotMoney(t *testing.T) {
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1, -1e-9, 1 << 63, 1e300} {
		if got, ok := toMicros(v); ok {
			t.Errorf("toMicros(%v) = %d, want a refusal", v, got)
		}
	}
	for v, want := range map[float64]int64{0: 0, 0.999: 0, 1.999: 1, 1 << 62: 1 << 62, 9223372036854774784: 9223372036854774784} {
		if got, ok := toMicros(v); !ok || got != want {
			t.Errorf("toMicros(%v) = %d, %v, want %d", v, got, ok, want)
		}
	}
}

func TestValue(t *testing.T) {
	e := model.Estimate{PCTR: 0.5, PCVR: 0.25}
	for _, c := range []struct {
		goal  dspv1.Goal
		price int64
		want  int64
		ok    bool
	}{
		{dspv1.Goal_GOAL_CPM, 42_700_000, 42_700, true},
		{dspv1.Goal_GOAL_CPM, 999, 0, true},
		{dspv1.Goal_GOAL_CPC, 1001, 500, true}, // rounded down
		{dspv1.Goal_GOAL_CPA, 1001, 125, true},
		{dspv1.Goal_GOAL_CPM, 0, 0, false},
		{dspv1.Goal_GOAL_CPC, -5, 0, false},
		{dspv1.Goal_GOAL_UNSPECIFIED, 100, 0, false},
	} {
		if got, ok := Value(c.goal, c.price, e); got != c.want || ok != c.ok {
			t.Errorf("Value(%v, %d) = %d, %v, want %d, %v", c.goal, c.price, got, ok, c.want, c.ok)
		}
	}
	for _, p := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -0.1, 1.1} {
		for _, e := range []model.Estimate{{PCTR: p, PCVR: 0.5}, {PCTR: 0.5, PCVR: p}} {
			if v, ok := Value(dspv1.Goal_GOAL_CPA, 1000, e); ok {
				t.Errorf("chances %+v gave %d", e, v)
			}
		}
		// The price of a thousand shows needs no chance.
		if v, ok := Value(dspv1.Goal_GOAL_CPM, 1000, model.Estimate{PCTR: p, PCVR: p}); !ok || v != 1 {
			t.Errorf("cpm with chance %v: %d, %v", p, v, ok)
		}
	}
	// A certain click on a goal of the largest price does not fit: float64
	// rounds it up to 2^63.
	if v, ok := Value(dspv1.Goal_GOAL_CPC, math.MaxInt64, model.Estimate{PCTR: 1}); ok {
		t.Errorf("Value of the largest price = %d, want a refusal", v)
	}
}

// brute is the best gain over every whole price.
func brute(value, low, high int64, w model.Win) float64 {
	best := 0.0
	for b := low; b <= high; b++ {
		best = max(best, float64(value-b)*winChance(w, b))
	}
	return best
}

func TestShadingAgainstEveryPrice(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 1000 {
		value := 1 + r.Int64N(100_000)
		cap := 1 + r.Int64N(120_000)
		floor := r.Int64N(value)
		if i%5 == 0 {
			floor = 0
		}
		// From flat to very steep curves around prices of any place in the range.
		beta := 0.3 + r.Float64()*8
		median := 1 + r.Float64()*150_000
		win := model.Win{Alpha: -beta * math.Log(median), Beta: beta}
		grid := 2 + r.IntN(30)

		low, high := max(floor, 1), min(value, cap)
		want := brute(value, low, max(high, low-1), win)
		q, ok := Price(value, Auction{First: true, FloorMicros: floor, CapMicros: cap, Win: win, Grid: grid})
		if !ok {
			if want > 1e-9 && high >= low {
				t.Fatalf("case %d: no price, the best gain is %v", i, want)
			}
			continue
		}
		if q.PriceMicros < low || q.PriceMicros > high {
			t.Fatalf("case %d: price %d outside %d..%d", i, q.PriceMicros, low, high)
		}
		got := float64(value-q.PriceMicros) * winChance(win, q.PriceMicros)
		if got < want*0.99 {
			t.Fatalf("case %d: gain %v at %d, the best is %v (value %d, floor %d, cap %d, beta %v, median %v, grid %d)",
				i, got, q.PriceMicros, want, value, floor, cap, beta, median, grid)
		}
	}
}

func TestNoPrice(t *testing.T) {
	win := model.Stub{}.Win(1, struct{ W, H uint32 }{})
	for name, c := range map[string]struct {
		value int64
		a     Auction
	}{
		"value below the floor":       {99, Auction{First: true, FloorMicros: 100, CapMicros: 1000, Win: win, Grid: 24}},
		"value below it, second":      {99, Auction{FloorMicros: 100, CapMicros: 1000, Win: win, Grid: 24}},
		"cap below the floor":         {1000, Auction{CapMicros: 99, FloorMicros: 100, Win: win, Grid: 24}},
		"no value":                    {0, Auction{CapMicros: 100, Win: win, Grid: 24}},
		"value at the floor: no gain": {100, Auction{First: true, FloorMicros: 100, CapMicros: 1000, Win: win, Grid: 24}},
		"no chance to win":            {1000, Auction{First: true, CapMicros: 1000, Win: model.Win{Alpha: -1e9}, Grid: 24}},
		"broken alpha":                {1000, Auction{First: true, CapMicros: 1000, Win: model.Win{Alpha: math.NaN()}, Grid: 24}},
		"broken beta":                 {1000, Auction{First: true, CapMicros: 1000, Win: model.Win{Beta: math.NaN()}, Grid: 24}},
	} {
		if q, ok := Price(c.value, c.a); ok {
			t.Errorf("%s: price %d", name, q.PriceMicros)
		}
	}
}

func TestSecondPriceBidsTheValueUpToTheCap(t *testing.T) {
	for _, c := range []struct{ value, floor, cap, want int64 }{
		{500, 0, 1000, 500}, {5000, 0, 1000, 1000}, {100, 100, 1000, 100}, {math.MaxInt64, 0, math.MaxInt64, math.MaxInt64},
	} {
		q, ok := Price(c.value, Auction{FloorMicros: c.floor, CapMicros: c.cap, Win: model.Stub{}.Win(1, struct{ W, H uint32 }{}), Grid: 24})
		if !ok || q.PriceMicros != c.want || q.ValueMicros != c.value {
			t.Errorf("%+v: %+v, %v", c, q, ok)
		}
	}
}

func TestShadingOfTheLargestRange(t *testing.T) {
	q, ok := Price(math.MaxInt64, Auction{First: true, CapMicros: math.MaxInt64, Win: model.Win{Alpha: -20, Beta: 1}, Grid: 24})
	if !ok || q.PriceMicros < 1 {
		t.Errorf("%+v, %v", q, ok)
	}
}

func TestBetter(t *testing.T) {
	gain := Quote{PriceMicros: 1, gain: 10, first: true}
	dear := Quote{PriceMicros: 100, gain: 5, first: true}
	if !gain.Better(dear) || dear.Better(gain) || gain.Better(gain) {
		t.Error("first price is ordered by the gain")
	}
	low, high := Quote{PriceMicros: 1, ValueMicros: 1}, Quote{PriceMicros: 2, ValueMicros: 2}
	capped := Quote{PriceMicros: 2, ValueMicros: 9}
	if !high.Better(low) || !capped.Better(high) || low.Better(high) {
		t.Error("second price is ordered by the price, then the value")
	}
}
