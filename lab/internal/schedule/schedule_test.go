package schedule

import (
	"math"
	"slices"
	"testing"
	"time"

	"dsp-lab/lab/internal/settings"
)

func seconds(n int) settings.Duration { return settings.Duration(time.Duration(n) * time.Second) }

func flat() (c [24]float64) {
	for i := range c {
		c[i] = 1.0 / 24
	}
	return c
}

func plan(t *testing.T, s settings.Scenario, curve [24]float64, epoch time.Time, scale int) *Plan {
	t.Helper()
	p, err := New(&s, curve, epoch, scale)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func moments(p *Plan, seed uint64, until time.Duration) []time.Duration {
	var out []time.Duration
	for a := p.Arrivals(seed); ; {
		at, ok := a.Next()
		if !ok || (until > 0 && at >= until) {
			return out
		}
		out = append(out, at)
	}
}

func count(m []time.Duration, from, to int) int {
	n := 0
	for _, at := range m {
		if at >= time.Duration(from)*time.Second && at < time.Duration(to)*time.Second {
			n++
		}
	}
	return n
}

// near is a count of a Poisson stream within five of its deviations.
func near(t *testing.T, what string, got int, want float64) {
	t.Helper()
	if math.Abs(float64(got)-want) > 5*math.Sqrt(want) {
		t.Errorf("%s: %d requests, want about %.0f", what, got, want)
	}
}

func TestConstIsPoisson(t *testing.T) {
	p := plan(t, settings.Scenario{
		Warmup: seconds(10), Duration: seconds(90), Load: settings.LoadShape{Shape: "const", RPS: 1000},
	}, flat(), time.Unix(0, 0), 1)
	m := moments(p, 1, 0)
	near(t, "total", len(m), 100_000)
	if !slices.IsSorted(m) || m[len(m)-1] >= 100*time.Second {
		t.Fatal("moments are not in order or pass the end")
	}
	// The gaps of a Poisson stream are exponential: the deviation is the mean.
	var sum, squares float64
	for i := 1; i < len(m); i++ {
		g := (m[i] - m[i-1]).Seconds()
		sum, squares = sum+g, squares+g*g
	}
	n := float64(len(m) - 1)
	mean := sum / n
	deviation := math.Sqrt(squares/n - mean*mean)
	if math.Abs(deviation/mean-1) > 0.03 {
		t.Errorf("gaps: mean %v, deviation %v", mean, deviation)
	}
	if !slices.Equal(m, moments(p, 1, 0)) || slices.Equal(m, moments(p, 2, 0)) {
		t.Error("one seed must give one schedule, another seed another")
	}
	if s := p.SegmentAt(5 * time.Second); !s.Warmup || s.Index != -1 {
		t.Error(s)
	}
	if s := p.SegmentAt(10 * time.Second); s.Warmup || s.Index != 0 || s.End != 100*time.Second {
		t.Error(s)
	}
}

func TestStep(t *testing.T) {
	p := plan(t, settings.Scenario{
		Warmup: seconds(30),
		Load: settings.LoadShape{
			Shape: "step", StartRPS: 1000, StepRPS: 500, StepDuration: seconds(60), StopWhen: &settings.StopWhen{},
		},
	}, flat(), time.Unix(0, 0), 1)
	if p.End() != 0 {
		t.Fatal("step has no end")
	}
	m := moments(p, 1, 210*time.Second)
	near(t, "warmup", count(m, 0, 30), 30_000)
	near(t, "step 0", count(m, 30, 90), 60_000)
	near(t, "step 1", count(m, 90, 150), 90_000)
	near(t, "step 2", count(m, 150, 210), 120_000)
	if s := p.SegmentAt(150 * time.Second); s.Index != 2 || s.RPS != 2000 || s.Start != 150*time.Second || s.End != 210*time.Second {
		t.Error(s)
	}
}

// spike_at is counted from the end of the warm-up.
func TestSpike(t *testing.T) {
	p := plan(t, settings.Scenario{
		Warmup: seconds(60), Duration: seconds(240),
		Load: settings.LoadShape{Shape: "spike", RPS: 500, SpikeFactor: 3, SpikeAt: seconds(90), SpikeFor: seconds(30)},
	}, flat(), time.Unix(0, 0), 1)
	m := moments(p, 1, 0)
	near(t, "before", count(m, 0, 150), 75_000)
	near(t, "spike", count(m, 150, 180), 45_000)
	near(t, "after", count(m, 180, 300), 60_000)
	for at, want := range map[int]string{59: "warmup", 60: "before", 150: "spike", 180: "after", 299: "after"} {
		if s := p.SegmentAt(time.Duration(at) * time.Second); s.Name != want {
			t.Errorf("second %d is %q, want %q", at, s.Name, want)
		}
	}
	if _, err := New(&settings.Scenario{
		Duration: seconds(100),
		Load:     settings.LoadShape{Shape: "spike", RPS: 1, SpikeFactor: 3, SpikeAt: seconds(90), SpikeFor: seconds(30)},
	}, flat(), time.Unix(0, 0), 1); err == nil {
		t.Error("a spike past the end")
	}
}

// A business day of 24 minutes: every minute has the rate of its hour, the hour
// without traffic included.
func TestDayFollowsBusinessHours(t *testing.T) {
	var curve [24]float64
	curve[12], curve[13], curve[15] = 0.25, 0.5, 0.25
	// The run starts at 12:00:00 of the business day.
	epoch := time.Date(2030, 1, 8, 12, 0, 0, 0, time.UTC)
	p := plan(t, settings.Scenario{
		Duration: seconds(240), Load: settings.LoadShape{Shape: "day", RPS: 100}, TimeScale: 60,
	}, curve, epoch, 60)
	m := moments(p, 1, 0)
	near(t, "12h", count(m, 0, 60), 100*24*0.25*60)
	near(t, "13h", count(m, 60, 120), 100*24*0.5*60)
	if n := count(m, 120, 180); n != 0 {
		t.Error("requests in an hour without traffic:", n)
	}
	near(t, "15h", count(m, 180, 240), 100*24*0.25*60)
	if got := p.Business(90 * time.Second); !got.Equal(epoch.Add(90 * time.Minute)) {
		t.Error(got)
	}
}
