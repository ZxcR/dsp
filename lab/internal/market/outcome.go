package market

import (
	"math"
	"time"

	"dsp-lab/lab/internal/rng"
)

// Outcome is what happens after a won auction (TZ 7.2). nurl is sent at once.
type Outcome struct {
	CTR, CVR  float64 // true probabilities
	Rendered  bool    // the impression: the pixel and burl follow after RenderDelay
	Clicked   bool
	Converted bool
	// RenderDelay is from the win, ClickDelay from the impression; both in the
	// technical time.
	RenderDelay, ClickDelay time.Duration
	// ConvDelay is from the click, in the business time.
	ConvDelay time.Duration
}

// Outcome tells what happens if the campaign wins the request number seq in the
// business hour.
func (m *Model) Outcome(a Attrs, campaign uint32, hour int, seq uint64) Outcome {
	o := Outcome{CTR: m.CTR(a, campaign, hour, seq), CVR: m.CVR()}
	r := rng.New(rng.Outcome, m.t.Seed, seq, uint64(campaign))
	o.Rendered = uniform(&r) < m.t.RenderShare
	click, convert := uniform(&r) < o.CTR, uniform(&r) < o.CVR
	o.Clicked = o.Rendered && click
	o.Converted = o.Clicked && convert
	o.RenderDelay = milliseconds(lognormal(&r, m.t.RenderDelayMs.Median, m.t.RenderDelayMs.Sigma))
	o.ClickDelay = milliseconds(lognormal(&r, m.t.ClickDelayMs.Median, m.t.ClickDelayMs.Sigma))
	o.ConvDelay = time.Duration(m.t.ConvDelayMin * float64(time.Minute))
	return o
}

func milliseconds(v float64) time.Duration {
	return time.Duration(math.Round(v * float64(time.Millisecond)))
}
