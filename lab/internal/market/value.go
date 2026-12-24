package market

import (
	"math"

	"dsp-lab/lab/internal/rng"
)

// CampaignValue is what one impression of the campaign is worth at the average
// CTR, micro-units: its CPM is a draw of campaign_value_cpm (TZ 7.2).
func (m *Model) CampaignValue(campaign uint32) int64 {
	r := rng.New("value", m.t.Seed, uint64(campaign))
	v := m.t.CampaignValueCPM
	return max(1, int64(math.Round(1000*lognormal(&r, v.Median, v.Sigma))))
}

// The goal prices below give the value v of an impression by the table of
// TZ 6.1 with pCTR = base_ctr and pCVR = base_cvr.

// GoalPriceCPM is for goal cpm: the value is goal_price / 1000.
func (m *Model) GoalPriceCPM(v int64) int64 { return v * 1000 }

// GoalPriceCPC is for goal cpc: the value is pCTR * goal_price.
func (m *Model) GoalPriceCPC(v int64) int64 {
	return int64(math.Round(float64(v) / m.t.BaseCTR))
}

// GoalPriceCPA is for goal cpa: the value is pCTR * pCVR * goal_price.
func (m *Model) GoalPriceCPA(v int64) int64 {
	return int64(math.Round(float64(v) / (m.t.BaseCTR * m.t.BaseCVR)))
}
