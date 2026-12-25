// Package catalog holds the campaigns of control: their form, the rules of their
// values, their rows and the message the other services get. The API, the
// snapshot and the import build that message here and nowhere else.
package catalog

import (
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// Statuses of a campaign.
const (
	Draft    = "draft"
	Active   = "active"
	Paused   = "paused"
	Archived = "archived" // final: nothing changes it any more
)

// Moderation of a creative.
const (
	Pending  = "pending"
	Approved = "approved"
	Rejected = "rejected"
)

var goals = map[string]dspv1.Goal{
	"cpm": dspv1.Goal_GOAL_CPM,
	"cpc": dspv1.Goal_GOAL_CPC,
	"cpa": dspv1.Goal_GOAL_CPA,
}

// Pacing of the spending of a day.
const (
	PacingEven = "even"
	PacingAsap = "asap"
)

// Targeting is the column "targeting". An empty list is no restriction.
type Targeting struct {
	Regions       []string `json:"regions,omitempty"`
	DeviceTypes   []uint32 `json:"device_types,omitempty"`
	OS            []string `json:"os,omitempty"`
	Languages     []string `json:"languages,omitempty"`
	IABCategories []string `json:"iab_categories,omitempty"`
	ExchangeIDs   []uint32 `json:"exchange_ids,omitempty"`
	Hours         []uint32 `json:"hours,omitempty"` // 0 is Monday 00:00 of the advertiser
	DomainsAllow  []string `json:"domains_allow,omitempty"`
	DomainsDeny   []string `json:"domains_deny,omitempty"`
	SegmentsAny   []uint32 `json:"segments_any,omitempty"`
	SegmentsNone  []uint32 `json:"segments_none,omitempty"`
}

// Fields are what the owner of a campaign sets. Money is in micro-units.
type Fields struct {
	Name              string     `json:"name"`
	Goal              string     `json:"goal"`
	GoalPriceMicros   int64      `json:"goal_price_micros"`
	MaxBidMicros      int64      `json:"max_bid_micros"`
	DailyBudgetMicros int64      `json:"daily_budget_micros"`
	TotalBudgetMicros *int64     `json:"total_budget_micros"` // nil: no total limit
	Pacing            string     `json:"pacing"`
	FreqCount         *int32     `json:"freq_count"` // nil with freq_hours: no frequency cap
	FreqHours         *int32     `json:"freq_hours"`
	Targeting         Targeting  `json:"targeting"`
	StartsAt          time.Time  `json:"starts_at"`
	EndsAt            *time.Time `json:"ends_at"` // nil: no end
}

// CreativeFields are what the owner of a creative sets.
type CreativeFields struct {
	Width         int32    `json:"width"`
	Height        int32    `json:"height"`
	ImageURL      string   `json:"image_url"`
	LandingURL    string   `json:"landing_url"`
	ADomain       string   `json:"adomain"`
	IABCategories []string `json:"iab_categories"`
	ERID          string   `json:"erid"` // empty: none
}

// Creative is one creative of a campaign.
type Creative struct {
	ID         int32  `json:"id"`
	CampaignID int32  `json:"campaign_id"`
	Moderation string `json:"moderation"`
	CreativeFields
}

// Campaign is a campaign with all its creatives.
type Campaign struct {
	ID           int32  `json:"id"`
	AdvertiserID int32  `json:"advertiser_id"`
	Status       string `json:"status"`
	Version      int64  `json:"version"`
	Fields
	Creatives []Creative `json:"creatives"`
}

// Record is a campaign with what its message takes from the advertiser.
type Record struct {
	Campaign
	Timezone         string
	AdvertiserStatus string
}

// Proto is the whole state of the campaign as the other services get it. Only
// approved creatives are in it. It is active when the campaign and the
// advertiser are, and there is a creative to show: the bidder leaves a campaign
// without creatives out of its index.
func (r *Record) Proto() *dspv1.Campaign {
	t := r.Targeting
	p := &dspv1.Campaign{
		Id:                uint32(r.ID),
		AdvertiserId:      uint32(r.AdvertiserID),
		Goal:              goals[r.Goal],
		GoalPriceMicros:   r.GoalPriceMicros,
		MaxBidMicros:      r.MaxBidMicros,
		DailyBudgetMicros: r.DailyBudgetMicros,
		StartsMs:          r.StartsAt.UnixMilli(),
		Timezone:          r.Timezone,
		PacingAsap:        r.Pacing == PacingAsap,
		Version:           uint64(r.Version),
		Targeting: &dspv1.Targeting{
			Regions: t.Regions, DeviceTypes: t.DeviceTypes, Os: t.OS, Languages: t.Languages,
			IabCategories: t.IABCategories, ExchangeIds: t.ExchangeIDs, Hours: t.Hours,
			DomainsAllow: t.DomainsAllow, DomainsDeny: t.DomainsDeny,
			SegmentsAny: t.SegmentsAny, SegmentsNone: t.SegmentsNone,
		},
	}
	if r.TotalBudgetMicros != nil {
		p.TotalBudgetMicros = *r.TotalBudgetMicros
	}
	if r.EndsAt != nil {
		p.EndsMs = r.EndsAt.UnixMilli()
	}
	if r.FreqCount != nil && r.FreqHours != nil {
		p.FreqCount, p.FreqHours = uint32(*r.FreqCount), uint32(*r.FreqHours)
	}
	for _, c := range r.Creatives {
		if c.Moderation != Approved {
			continue
		}
		p.Creatives = append(p.Creatives, &dspv1.Creative{
			Id: uint32(c.ID), Width: uint32(c.Width), Height: uint32(c.Height),
			ImageUrl: c.ImageURL, LandingUrl: c.LandingURL, Adomain: c.ADomain,
			IabCategories: c.IABCategories, Erid: c.ERID,
		})
	}
	p.Active = r.Status == Active && r.AdvertiserStatus == "active" && len(p.Creatives) > 0
	return p
}
