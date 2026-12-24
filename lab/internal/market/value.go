package market

import (
	"errors"
	"math"

	"dsp-lab/lab/internal/rng"
)

// ErrMoney means that the settings of the market give an amount that is not a
// number of micro-units.
var ErrMoney = errors.New("market: an amount of money out of range")

// toMicros is the only way from floating point to money: it rounds and refuses
// NaN, a negative amount and what does not fit into int64, infinity included.
func toMicros(v float64) (int64, error) {
	v = math.Round(v)
	// float64(MaxInt64) is 2^63, the first number that does not fit.
	if math.IsNaN(v) || v < 0 || v >= math.MaxInt64 {
		return 0, ErrMoney
	}
	return int64(v), nil
}

// CampaignValue is what one impression of the campaign is worth at the average
// CTR, micro-units: its CPM is a draw of campaign_value_cpm (TZ 7.2).
func (m *Model) CampaignValue(campaign uint32) (int64, error) {
	r := rng.New(rng.CampaignValue, m.t.Seed, uint64(campaign))
	v := m.t.CampaignValueCPM
	micros, err := toMicros(1000 * lognormal(&r, v.Median, v.Sigma))
	if err != nil {
		return 0, err
	}
	return max(1, micros), nil
}

// The goal prices below give the value v of an impression by the table of
// TZ 6.1 with pCTR = base_ctr and pCVR = base_cvr.

// GoalPriceCPM is for goal cpm: the value is goal_price / 1000.
func (m *Model) GoalPriceCPM(v int64) (int64, error) {
	if v < 0 || v > math.MaxInt64/1000 {
		return 0, ErrMoney
	}
	return v * 1000, nil
}

// GoalPriceCPC is for goal cpc: the value is pCTR * goal_price.
func (m *Model) GoalPriceCPC(v int64) (int64, error) {
	return toMicros(float64(v) / m.t.BaseCTR)
}

// GoalPriceCPA is for goal cpa: the value is pCTR * pCVR * goal_price.
func (m *Model) GoalPriceCPA(v int64) (int64, error) {
	return toMicros(float64(v) / (m.t.BaseCTR * m.t.BaseCVR))
}
