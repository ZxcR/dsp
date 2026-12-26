package rng

// Label names what a stream draws. Every label of the laboratory is here: two
// uses of one label with one key give the same numbers. A test fails on a
// repeated value and on a label written elsewhere.
type Label string

// Streams of the truth of the market.
const (
	Activity         Label = "activity"
	Visit            Label = "visit"
	User             Label = "user"
	UserID           Label = "user id"
	CompetitorDomain Label = "competitor domain"
	Competitor       Label = "competitor"
	Calibration      Label = "calibration"
	Noise            Label = "noise"
	Outcome          Label = "outcome"
	DomainCategory   Label = "domain category"
	Publisher        Label = "publisher"
	CampaignCategory Label = "campaign category"
	CampaignValue    Label = "value"
)

// Effects of the fields of traffic.ctr_effects on the CTR.
const (
	EffectDomain           Label = "domain"
	EffectCampaign         Label = "campaign effect"
	EffectCampaignCategory Label = "campaign_category"
	EffectDevice           Label = "device"
	EffectSize             Label = "size"
	EffectRegion           Label = "region"
	EffectHourOfDay        Label = "hour_of_day"
)

// Streams of the campaigns and of the requests.
const (
	Campaign  Label = "campaign"
	Timezone  Label = "timezone"
	Active    Label = "active"
	Request   Label = "request"
	RequestID Label = "request id"
)

// Edit is the stream of the campaigns that the edits of a run change.
const Edit Label = "edit"

// Arrival is the stream of the moments of sending (TZ 7.1).
const Arrival Label = "arrival"
