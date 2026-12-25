package settings

import (
	"errors"
	"time"

	"go.yaml.in/yaml/v3"
)

// Duration is a time written as "90s" or "2m".
type Duration time.Duration

// UnmarshalText reads a duration above zero.
func (d *Duration) UnmarshalText(text []byte) error {
	v, err := time.ParseDuration(string(text))
	if err != nil || v <= 0 {
		return errors.New("want a duration above zero, like 90s")
	}
	*d = Duration(v)
	return nil
}

// Lognormal is a distribution given by its median and the sigma of the
// logarithm.
type Lognormal struct {
	Median float64 `yaml:"median"`
	Sigma  float64 `yaml:"sigma"`
}

// Traffic is configs/traffic.yaml: the model of the market (TZ 7.2).
type Traffic struct {
	Seed              uint64  `yaml:"seed"`
	Users             int     `yaml:"users"`
	UserActivitySigma float64 `yaml:"user_activity_sigma"`
	UserKnownShare    float64 `yaml:"user_known_share"`
	ConsentShare      float64 `yaml:"consent_share"`
	Domains           int     `yaml:"domains"`
	Publishers        int     `yaml:"publishers"`
	Categories        int     `yaml:"categories"`
	Regions           int     `yaml:"regions"`
	Zipf              struct {
		Domains float64 `yaml:"domains"`
		Regions float64 `yaml:"regions"`
	} `yaml:"zipf"`
	UnsuitableShare  float64            `yaml:"unsuitable_share"`
	Sizes            map[string]float64 `yaml:"sizes"`
	DeviceTypes      map[int]float64    `yaml:"device_types"`
	AuctionType      map[int]float64    `yaml:"auction_type"`
	FloorCPM         Lognormal          `yaml:"floor_cpm"`
	CompetitorCPM    Competitor         `yaml:"competitor_cpm"`
	CampaignValueCPM Lognormal          `yaml:"campaign_value_cpm"`
	RenderShare      float64            `yaml:"render_share"`
	RenderDelayMs    Lognormal          `yaml:"render_delay_ms"`
	ClickDelayMs     Lognormal          `yaml:"click_delay_ms"`
	ConvDelayMin     float64            `yaml:"conv_delay_business_min"`
	BaseCTR          float64            `yaml:"base_ctr"`
	BaseCVR          float64            `yaml:"base_cvr"`
	CTREffects       CTREffects         `yaml:"ctr_effects"`
	HiddenNoise      float64            `yaml:"hidden_noise"`
	DayCurve         [24]float64        `yaml:"day_curve"`
}

// Competitor is the best bid of the others.
type Competitor struct {
	Median      float64 `yaml:"median"`
	Sigma       float64 `yaml:"sigma"`
	DomainSigma float64 `yaml:"domain_sigma"`
}

// CTREffects are the spreads of what each field adds to the logit of the CTR.
type CTREffects struct {
	Domain           float64 `yaml:"domain"`
	Campaign         float64 `yaml:"campaign"`
	CampaignCategory float64 `yaml:"campaign_category"`
	Device           float64 `yaml:"device"`
	Size             float64 `yaml:"size"`
	Region           float64 `yaml:"region"`
	HourOfDay        float64 `yaml:"hour_of_day"`
}

// Exchange is one entry of configs/exchanges.yaml.
type Exchange struct {
	ID                 uint32 `yaml:"id"`
	Name               string `yaml:"name"`
	Enabled            bool   `yaml:"enabled"`
	Currency           string `yaml:"currency"`
	DefaultAuctionType int    `yaml:"default_auction_type"`
	SendsBURL          bool   `yaml:"sends_burl"`
	QPSLimit           int    `yaml:"qps_limit"`
}

// Scenario is one entry of configs/scenarios.yaml with the overrides applied.
type Scenario struct {
	Warmup          Duration             `yaml:"warmup,optional"`
	Duration        Duration             `yaml:"duration,optional"` // not for load.shape step
	Load            LoadShape            `yaml:"load"`
	Budgets         Budgets              `yaml:"budgets"`
	Faults          Faults               `yaml:"faults,optional"`
	Verify          []string             `yaml:"verify"`
	Limits          Limits               `yaml:"limits,optional"`
	Control         *Control             `yaml:"control,optional"`
	ActiveCampaigns int                  `yaml:"active_campaigns,optional"` // 0 = all
	TimeScale       int                  `yaml:"time_scale,optional"`       // 1 if not given
	Settings        map[string]yaml.Node `yaml:"settings,optional"`
	Market          yaml.Node            `yaml:"market,optional"` // already applied to Run.Traffic
}

// LoadShape is the section load: the shape of the offered load.
type LoadShape struct {
	Shape        string    `yaml:"shape"` // const, step, spike or day
	RPS          int       `yaml:"rps,optional"`
	StartRPS     int       `yaml:"start_rps,optional"`
	StepRPS      int       `yaml:"step_rps,optional"`
	StepDuration Duration  `yaml:"step_duration,optional"`
	StopWhen     *StopWhen `yaml:"stop_when,optional"`
	SpikeFactor  float64   `yaml:"spike_factor,optional"`
	SpikeAt      Duration  `yaml:"spike_at,optional"`
	SpikeFor     Duration  `yaml:"spike_duration,optional"`
}

// StopWhen ends the steps of a ramp.
type StopWhen struct {
	TimeoutShare float64 `yaml:"timeout_share"`
	P99Ms        float64 `yaml:"p99_ms"`
}

// Budgets of a run. DemandFactor 0 means that budgets do not limit bids.
type Budgets struct {
	DemandFactor int64  `yaml:"demand_factor"`
	Pacing       string `yaml:"pacing"` // asap or even
}

// Faults of a run (TZ 7.4).
type Faults struct {
	DupShare       float64  `yaml:"dup_share,optional"`
	LateShare      float64  `yaml:"late_share,optional"`
	LostShare      float64  `yaml:"lost_share,optional"`
	ForgedShare    float64  `yaml:"forged_share,optional"`
	OverpriceShare float64  `yaml:"overprice_share,optional"`
	Actions        []Action `yaml:"actions,optional"`
}

// Action is a failure made at a moment of the run.
type Action struct {
	At      Duration `yaml:"at"`
	Action  string   `yaml:"action"` // kill, pause or netem
	Target  string   `yaml:"target"`
	For     Duration `yaml:"for,optional"`
	DelayMs int      `yaml:"delay_ms,optional"`
}

// Limits of the checks; nil means the scenario sets none.
type Limits struct {
	TimeoutShareMax       *float64 `yaml:"timeout_share_max,optional"`
	P99MsMax              *float64 `yaml:"p99_ms_max,optional"`
	OverspendShareMax     *float64 `yaml:"overspend_share_max,optional"`
	RecoverSMax           *float64 `yaml:"recover_s_max,optional"`
	LateAnswerShareMax    *float64 `yaml:"late_answer_share_max,optional"`
	PauseSMax             *float64 `yaml:"pause_s_max,optional"`
	PacingDeviationMax    *float64 `yaml:"pacing_deviation_max,optional"`
	DeliveryShareMin      *float64 `yaml:"delivery_share_min,optional"`
	FreqViolationShareMax *float64 `yaml:"freq_violation_share_max,optional"`
	CalibrationMin        *float64 `yaml:"calibration_min,optional"`
	CalibrationMax        *float64 `yaml:"calibration_max,optional"`
	CTRGapClosedMin       *float64 `yaml:"ctr_gap_closed_min,optional"`
	PriceEfficiencyMin    *float64 `yaml:"price_efficiency_min,optional"`
	GainVersusDiscountMin *float64 `yaml:"gain_vs_discount_min,optional"`
	// TraceP99Ms is the p99 above which the trace of the bidder is saved, in
	// place of the limit of the scenario. No check reads it.
	TraceP99Ms *float64 `yaml:"trace_p99_ms,optional"`
}

// Control is the work of the API during a run.
type Control struct {
	EditsPerS int `yaml:"edits_per_s"`
	Pause     struct {
		At        Duration `yaml:"at"`
		Campaigns int      `yaml:"campaigns"`
	} `yaml:"pause"`
}

// Keys are the values of default.yaml and the profile that lab needs, with the
// profile, the variables DSP_* and the settings of the scenario applied.
type Keys struct {
	TmaxDefaultMs      int
	GlobalMaxBidMicros int64
	BidExpS            int
	OpenWindowS        int
	Seed               *Seed // nil without a profile: only profiles give sizes
}

// Seed is the section seed of a profile.
type Seed struct {
	Advertisers int `yaml:"advertisers"`
	Campaigns   int `yaml:"campaigns"`
	Profiles    int `yaml:"profiles"`
}
