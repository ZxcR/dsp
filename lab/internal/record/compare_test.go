package record

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

// measured is a good run with the two main figures.
func measured(id int, cpu, p99 float64) *Record {
	r := good()
	r.RunID = strconv.Itoa(id)
	r.Bidder.CPUUsPerRequest = &cpu
	r.Exchange.Total.P99Us = int64(p99)
	return r
}

// pairs draws runs with 2 % of noise; the variant is shifted by factor.
func pairs(r *rand.Rand, n int, factor float64) (base, variant []*Record) {
	draw := func(mean float64) float64 { return mean * (1 + 0.02*r.NormFloat64()) }
	for i := range n {
		base = append(base, measured(2*i+1, draw(200), draw(10_000)))
		variant = append(variant, measured(2*i+2, draw(200*factor), draw(10_000*factor)))
	}
	return base, variant
}

// With equal distributions a comparison says "better" or "worse" about any of
// the main figures in at most 5 % of the cases.
func TestNoFalseConclusions(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{3, 5} {
		const repeats = 2000
		wrong := 0
		for range repeats {
			c, err := Compare(pairs(r, n, 1))
			if err != nil || !c.Concluded() {
				t.Fatal(err, c)
			}
			if c.Metrics[0].Verdict != Same || c.Metrics[1].Verdict != Same {
				wrong++
			}
		}
		t.Logf("%d pairs: %d of %d", n, wrong, repeats)
		if wrong*100 > 5*repeats {
			t.Errorf("%d pairs: %d false conclusions of %d", n, wrong, repeats)
		}
		// The interval is not so wide that it never concludes.
		if wrong*100 < 2*repeats {
			t.Errorf("%d pairs: only %d false conclusions of %d", n, wrong, repeats)
		}
	}
}

// A real difference of 10 % at 2 % of noise is found with five pairs: in 99 of
// 100 cases at least, as the deviation is estimated from five values only.
func TestRealDifferenceIsFound(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for factor, want := range map[float64]string{1.1: Worse, 0.9: Better} {
		const repeats = 2000
		missed := 0
		for range repeats {
			c, err := Compare(pairs(r, 5, factor))
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range c.Metrics[:2] {
				if m.Verdict != want {
					missed++
				} else if !(m.Low <= m.Change && m.Change <= m.High) {
					t.Fatalf("factor %v: %+v", factor, m)
				}
			}
		}
		t.Logf("factor %v: missed %d of %d", factor, missed, 2*repeats)
		if missed*100 > 2*repeats {
			t.Errorf("factor %v: missed %d times", factor, missed)
		}
	}
}

// The table of Student's t against the density integrated here.
func TestQuantiles(t *testing.T) {
	for i, q := range tQuantiles {
		df := float64(i + 1)
		lg := func(x float64) float64 { v, _ := math.Lgamma(x); return v }
		norm := math.Exp(lg((df+1)/2)-lg(df/2)) / math.Sqrt(df*math.Pi)
		// Simpson over (0, q): the probability between is 0.5 - 0.0125.
		const steps = 20_000
		sum, h := 0.0, q/steps
		for k := range steps + 1 {
			x := float64(k) * h
			w := 2.0
			switch {
			case k == 0 || k == steps:
				w = 1
			case k%2 == 1:
				w = 4
			}
			sum += w * norm * math.Pow(1+x*x/df, -(df+1)/2)
		}
		if got := sum * h / 3; math.Abs(got-0.4875) > 1e-4 {
			t.Errorf("df %d: %v holds %v", i+1, q, got)
		}
	}
}

func TestCompareRefuses(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	// Two pairs: no conclusion, however large the difference.
	c, err := Compare(pairs(r, 2, 2))
	if err != nil || c.Concluded() || c.Metrics[0].Verdict != None || !strings.Contains(c.Markdown(), "вывода нет") {
		t.Error(err, c.Metrics[0])
	}
	// An invalid run, a failed check and runs that are no pair drop their pair.
	for name, spoil := range map[string]func(r *Record){
		"invalid":     func(r *Record) { r.Invalid = []string{"swap"} },
		"failed":      func(r *Record) { r.Exchange.Total.Invalid = 1 },
		"leak":        func(r *Record) { r.Leaks = []Leak{{"lab", "токен", 1}} },
		"unmeasured":  func(r *Record) { r.Unmeasured = true },
		"interrupted": func(r *Record) { r.Invalid = []string{"прогон прерван"}; r.Interrupted = true },
		"other seed":  func(r *Record) { r.Seed = 9 },
	} {
		base, variant := pairs(r, 3, 1)
		spoil(variant[1])
		c, err := Compare(base, variant)
		if err != nil || len(c.Used) != 2 || len(c.Dropped) != 1 || c.Concluded() {
			t.Errorf("%s: %v %+v", name, err, c)
		}
	}
	base, variant := pairs(r, 3, 1)
	if _, err := Compare(base, variant[:2]); err == nil {
		t.Error("uneven")
	}
	if _, err := Compare(base, base); err == nil {
		t.Error("the same runs")
	}
	// A figure that was not measured is left out, not taken for zero.
	base[0].Bidder.CPUUsPerRequest = nil
	c, err = Compare(base, variant)
	if err != nil || c.Metrics[0].Pairs != 2 || c.Metrics[1].Pairs != 3 || c.Concluded() {
		t.Error(err, c.Metrics)
	}
}

// Runs of one side that did not run the same are not noise.
func TestCompareWantsAlikeRuns(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	for name, tc := range map[string]struct {
		spoil func(r *Record)
		want  string
	}{
		"settings": {func(r *Record) { r.SettingsHash = "other" }, "разные настройки"},
		"image":    {func(r *Record) { r.Images = map[string]Image{"bidder": {Ref: "b:v2", ID: "2"}} }, "разные образы bidder"},
		"same tag": {func(r *Record) { r.Images = map[string]Image{"bidder": {Ref: "b:v1", ID: "2"}} }, "разные образы bidder"},
	} {
		for side := range 2 {
			base, variant := pairs(r, 3, 1)
			for _, run := range append(append([]*Record{}, base...), variant...) {
				run.Images = map[string]Image{"bidder": {Ref: "b:v1", ID: "1"}}
			}
			tc.spoil([][]*Record{base, variant}[side][1])
			if _, err := Compare(base, variant); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Error(name, side, err)
			}
		}
	}
	// The same image under another reference: its tag has moved since.
	moved, other := pairs(r, 3, 1)
	for i, run := range append(append([]*Record{}, moved...), other...) {
		run.Images = map[string]Image{"bidder": {Ref: "b:v1", ID: "1"}}
		if i%2 == 1 {
			run.Images["bidder"] = Image{Ref: "sha256:1", ID: "1"}
		}
	}
	if c, err := Compare(moved, other); err != nil || len(c.Used) != 3 {
		t.Error("a moved tag:", err, c)
	}
	// Base and variant may differ from each other: that is what is compared.
	base, variant := pairs(r, 3, 1)
	for _, run := range variant {
		run.SettingsHash, run.Images = "variant", map[string]Image{"bidder": {Ref: "b:v2", ID: "2"}}
	}
	if c, err := Compare(base, variant); err != nil || len(c.Used) != 3 {
		t.Error(err, c)
	}
}

// A variant that sheds or refuses more is told apart, whatever its speed.
func TestCompareWarnsAboutShares(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	for name, tc := range map[string]struct {
		spoil func(r *Record)
		warns string
	}{
		"same":       {func(r *Record) {}, ""},
		"sheds":      {func(r *Record) { r.Bidder.ShedShare = ptr(0.05) }, "доля shed"},
		"fewer bids": {func(r *Record) { r.Exchange.Total.Won, r.Exchange.Total.Nobid = 700, 300 }, "доля ставок"},
	} {
		base, variant := pairs(r, 3, 1)
		for _, run := range append(append([]*Record{}, base...), variant...) {
			run.Bidder.ShedShare = ptr(0)
		}
		for _, run := range variant {
			tc.spoil(run)
		}
		c, err := Compare(base, variant)
		if err != nil {
			t.Fatal(err)
		}
		warned := strings.Join(c.Warnings, "\n")
		if (tc.warns == "") != (warned == "") || !strings.Contains(warned, tc.warns) {
			t.Error(name, c.Warnings)
		}
		if tc.warns != "" && !strings.Contains(c.Markdown(), "**Предупреждение:**") {
			t.Error(name, c.Markdown())
		}
	}
}
