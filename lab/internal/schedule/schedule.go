// Package schedule is the open model of the load (TZ 7.1): the moments of
// sending are a Poisson stream fixed by the seed, whatever the answers are.
package schedule

import (
	"fmt"
	"math"
	"time"

	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
)

// Segment is a part of a run that is judged on its own: the warm-up, a step of
// step, a phase of spike, or the whole measurement.
type Segment struct {
	Index  int // 0 is the first of the measurement; -1 is the warm-up
	Name   string
	RPS    int           // offered; the average of a day for day
	Start  time.Duration // from the start of the run
	End    time.Duration
	Warmup bool
}

// Plan is the rate of a run over time.
type Plan struct {
	load             settings.LoadShape
	warmup, duration time.Duration
	// For day: the share of each business hour, the business time at the start
	// and how fast it runs.
	curve [24]float64
	epoch time.Time
	scale int
}

// New makes the plan of a scenario. epoch is the business time at the start of
// the run, scale how many business seconds pass in one; only day uses them.
func New(s *settings.Scenario, curve [24]float64, epoch time.Time, scale int) (*Plan, error) {
	p := &Plan{
		load: s.Load, warmup: time.Duration(s.Warmup), duration: time.Duration(s.Duration),
		curve: curve, epoch: epoch, scale: max(scale, 1),
	}
	switch s.Load.Shape {
	case "const", "day":
	case "spike":
		if time.Duration(s.Load.SpikeAt+s.Load.SpikeFor) > p.duration {
			return nil, fmt.Errorf("schedule: the spike ends after the duration %v", p.duration)
		}
	case "step":
		if s.Load.StepDuration <= 0 || s.Load.StopWhen == nil {
			return nil, fmt.Errorf("schedule: step needs step_duration and stop_when")
		}
	default:
		return nil, fmt.Errorf("schedule: unknown shape %q", s.Load.Shape)
	}
	return p, nil
}

// End is when the last request may be sent; 0 means that the plan has no end.
func (p *Plan) End() time.Duration {
	if p.load.Shape == "step" {
		return 0
	}
	return p.warmup + p.duration
}

// SegmentAt is the segment of a moment of the run.
func (p *Plan) SegmentAt(t time.Duration) Segment {
	l := &p.load
	base := l.RPS
	if l.Shape == "step" {
		base = l.StartRPS
	}
	if t < p.warmup {
		return Segment{Index: -1, Name: "warmup", RPS: base, End: p.warmup, Warmup: true}
	}
	switch l.Shape {
	case "step":
		length := time.Duration(l.StepDuration)
		k := int((t - p.warmup) / length)
		start := p.warmup + time.Duration(k)*length
		return Segment{Index: k, Name: "step", RPS: l.StartRPS + k*l.StepRPS, Start: start, End: start + length}
	case "spike":
		from := p.warmup + time.Duration(l.SpikeAt)
		to := from + time.Duration(l.SpikeFor)
		switch {
		case t < from:
			return Segment{Index: 0, Name: "before", RPS: l.RPS, Start: p.warmup, End: from}
		case t < to:
			return Segment{Index: 1, Name: "spike", RPS: int(math.Round(float64(l.RPS) * l.SpikeFactor)), Start: from, End: to}
		default:
			return Segment{Index: 2, Name: "after", RPS: l.RPS, Start: to, End: p.End()}
		}
	default:
		return Segment{Index: 0, Name: l.Shape, RPS: l.RPS, Start: p.warmup, End: p.End()}
	}
}

// Rate is the offered load at t and the moment until which it stays.
func (p *Plan) Rate(t time.Duration) (rps float64, until time.Duration) {
	s := p.SegmentAt(t)
	rps, until = float64(s.RPS), s.End
	if p.load.Shape != "day" {
		return rps, until
	}
	// The rate of a business hour: its share of the day against 1/24.
	business := p.Business(t).UTC()
	left := business.Truncate(time.Hour).Add(time.Hour).Sub(business)
	// Rounded up, so that the next call is in the next hour.
	hourEnd := t + (left+time.Duration(p.scale)-1)/time.Duration(p.scale)
	if s.End > t {
		hourEnd = min(hourEnd, s.End)
	}
	return float64(p.load.RPS) * 24 * p.curve[business.Hour()], hourEnd
}

// Business is the business time at t.
func (p *Plan) Business(t time.Duration) time.Time { return p.epoch.Add(t * time.Duration(p.scale)) }

// Arrivals are the moments of sending of one run.
type Arrivals struct {
	plan *Plan
	r    rng.R
	at   time.Duration
}

// Arrivals of the seed: the same seed and plan give the same moments.
func (p *Plan) Arrivals(seed uint64) *Arrivals {
	return &Arrivals{plan: p, r: rng.New(rng.Arrival, seed)}
}

// Next is the next moment from the start of the run; false after the end.
func (a *Arrivals) Next() (time.Duration, bool) {
	// How many requests of a unit rate pass until this one.
	need := -math.Log1p(-float64(a.r.Uint64()>>11) / (1 << 53))
	end := a.plan.End()
	for end == 0 || a.at < end {
		rps, until := a.plan.Rate(a.at)
		capacity := rps * (until - a.at).Seconds()
		if need < capacity {
			a.at += time.Duration(need / rps * float64(time.Second))
			return a.at, true
		}
		need -= capacity
		a.at = until
	}
	return 0, false
}
