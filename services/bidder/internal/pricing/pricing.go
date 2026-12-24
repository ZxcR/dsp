// Package pricing turns the chances of a show into the value of it and the
// value into a price (TZ 6.1, "Ценность и цена"). Fractions end here: what
// leaves the package as money is int64. The last step of the price, its caps,
// is in package engine, which has no fractions at all.
package pricing

import (
	"math"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/services/bidder/internal/model"
)

// toMicros is the only place where a fraction becomes money. It rounds down and
// refuses NaN, infinities, negative numbers and what does not fit into int64.
func toMicros(v float64) (int64, bool) {
	// float64(math.MaxInt64) is 2^63, the first number that does not fit.
	if !(v >= 0 && v < math.MaxInt64) {
		return 0, false
	}
	return int64(v), true
}

func isChance(p float64) bool { return p >= 0 && p <= 1 }

// Value is the value of one show for a campaign, in micro-units. ok is false
// when it cannot be told: an unknown goal, a price of the goal that is not
// positive or a chance outside 0..1.
func Value(goal dspv1.Goal, goalPriceMicros int64, e model.Estimate) (int64, bool) {
	if goalPriceMicros <= 0 {
		return 0, false
	}
	switch goal {
	case dspv1.Goal_GOAL_CPM: // the price of a thousand shows, no chances
		return goalPriceMicros / 1000, true
	case dspv1.Goal_GOAL_CPC:
		if !isChance(e.PCTR) {
			return 0, false
		}
		return toMicros(e.PCTR * float64(goalPriceMicros))
	case dspv1.Goal_GOAL_CPA:
		if !isChance(e.PCTR) || !isChance(e.PCVR) {
			return 0, false
		}
		return toMicros(e.PCTR * e.PCVR * float64(goalPriceMicros))
	default:
		return 0, false
	}
}

// Auction is what the price depends on besides the value.
type Auction struct {
	First       bool // first price, otherwise second
	FloorMicros int64
	CapMicros   int64 // the most the campaign may pay for one show
	Win         model.Win
	Grid        int // points of model.shading_grid, at least 2
}

// Quote is the price for one candidate, before exploration and the last caps.
type Quote struct {
	PriceMicros int64
	ValueMicros int64
	PWin        float64
	gain        float64 // expected (value - price) of a first price auction
	first       bool
}

// Better tells which of two quotes of one auction type to try first: by the
// expected gain in a first price auction, by the price in a second price one,
// where the price is the value up to the cap.
func (q Quote) Better(o Quote) bool {
	if q.first && q.gain != o.gain {
		return q.gain > o.gain
	}
	if q.PriceMicros != o.PriceMicros {
		return q.PriceMicros > o.PriceMicros
	}
	return q.ValueMicros > o.ValueMicros
}

func winChance(w model.Win, price int64) float64 {
	return 1 / (1 + math.Exp(-(w.Alpha + w.Beta*math.Log(float64(price)))))
}

// Price returns the price for a show of the given value. ok is false when there
// is none to bid (the reason low_value): the value or the cap is below the
// floor, or no price of a first price auction has a positive gain.
func Price(valueMicros int64, a Auction) (Quote, bool) {
	// A bid is positive, whatever the floor.
	low := max(a.FloorMicros, 1)
	high := min(valueMicros, a.CapMicros)
	if high < low {
		return Quote{}, false
	}
	if !a.First {
		return Quote{PriceMicros: high, ValueMicros: valueMicros, PWin: winChance(a.Win, high)}, true
	}
	return shade(valueMicros, low, high, a)
}

// shade looks for the price in [low, high] with the largest
// (value - b) * P(win | b): a grid, then between the neighbours of its best point.
func shade(value, low, high int64, a Auction) (Quote, bool) {
	best := Quote{ValueMicros: value, first: true}
	try := func(b int64) bool {
		p := winChance(a.Win, b)
		// False for NaN too, so that broken parameters give no price.
		if gain := float64(value-b) * p; gain > best.gain {
			best.PriceMicros, best.PWin, best.gain = b, p, gain
			return true
		}
		return false
	}

	n := int64(max(a.Grid, 2))
	step, rest := (high-low)/(n-1), (high-low)%(n-1)
	point := func(i int64) int64 { return low + step*i + rest*i/(n-1) }
	at := int64(-1)
	for i := range n {
		if try(point(i)) {
			at = i
		}
	}

	// The gain rises and then falls, and it rises at b while
	// (value - b) * Beta * (1 - P) > b. Without a point of positive gain on the
	// grid the top can only be next to low.
	from, to := point(max(at-1, 0)), point(min(max(at, 0)+1, n-1))
	for to-from > 1 {
		mid := from + (to-from)/2
		if float64(value-mid)*a.Win.Beta*(1-winChance(a.Win, mid)) > float64(mid) {
			from = mid
		} else {
			to = mid
		}
	}
	try(from)
	try(to)
	return best, best.PriceMicros > 0
}
