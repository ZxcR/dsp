// Package choices holds every number of the market that neither the TZ nor
// configs/ give. They are choices of the laboratory: change them here.
package choices

// Campaigns.
const (
	// Shares of the goals, percent; the rest is cpa.
	GoalCPMPercent = 30
	GoalCPCPercent = 50

	// MaxBidValueFactor: max_bid of a campaign is its value of an impression at
	// the average CTR times this, so that a good request is not capped. It never
	// exceeds bidder.global_max_bid_micros.
	MaxBidValueFactor = 5

	// NoBudgetMicros is the daily budget of demand_factor 0 (TZ 7.3).
	NoBudgetMicros = 1_000_000_000_000_000

	// AdvertiserCategories is how many top level IAB categories (IAB1 and on)
	// campaigns belong to. IAB25 and IAB26 are left to bcat of the requests.
	AdvertiserCategories = 24

	// Creatives of a campaign, of different sizes: percent of campaigns with one
	// and with two; the rest have three.
	OneCreativePercent  = 50
	TwoCreativesPercent = 30

	// ErIDPercent of the creatives carry erid.
	ErIDPercent = 50
)

// Targeting. Each percent is the share of campaigns that limit the dimension.
// Together they give 250-350 matching campaigns out of 50 000.
const (
	RegionPercent = 92
	RegionsMin    = 1
	RegionsMax    = 6
	CategoryPct   = 80
	CategoriesMin = 10
	CategoriesMax = 30
	DevicePercent = 50
	DevicesMax    = 2
	OSPercent     = 15
	LanguagePct   = 25
	ExchangePct   = 10
	DenyPercent   = 10
	DenyMin       = 5
	DenyMax       = 20
	AllowPercent  = 1
	AllowMin      = 100
	AllowMax      = 300

	// Hours: the same span of hours on each chosen day. Of the campaigns with
	// hours some work only from Monday to Friday, some only at the weekend.
	HoursPercent  = 30
	WeekdaysPct   = 25
	WeekendsPct   = 5
	HoursSpanMin  = 10
	HoursSpanMax  = 16
	HoursFirstMin = 6
	HoursFirstMax = 10
)

// Requests.
const (
	PoolSize = 100_000

	// Of the unsuitable requests, percent with a video impression and no banner;
	// the rest ask for a banner size that no campaign has.
	UnsuitableVideoPercent = 20
)

// Timezones of the advertisers; one of them is off by half an hour.
var Timezones = []string{
	"Europe/Moscow", "Europe/Moscow", "Europe/Moscow", "Europe/Moscow",
	"Europe/Kaliningrad", "Asia/Yekaterinburg", "Asia/Novosibirsk", "Asia/Vladivostok", "Asia/Kolkata",
}

// ForeignSizes are banner sizes of unsuitable requests, {width, height}.
var ForeignSizes = [][2]int{{468, 60}, {120, 600}, {200, 200}, {336, 280}, {234, 60}}

// OS of the devices by the OpenRTB device type, and the languages; a value that
// is repeated is more frequent.
var (
	OSByDevice = map[int][]string{
		1: {"Android", "iOS"},
		2: {"Windows", "Windows", "Windows", "macOS", "Linux"},
		4: {"Android", "Android", "Android", "iOS"},
		5: {"Android", "iOS"},
	}
	// OSOther is for a device type that traffic.yaml adds.
	OSOther   = []string{"Linux"}
	Languages = []string{"ru", "ru", "ru", "ru", "ru", "ru", "ru", "en", "en", "kk"}
)
