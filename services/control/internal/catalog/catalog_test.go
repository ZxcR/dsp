package catalog

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
)

func ptr[T any](v T) *T { return &v }

var start = time.Date(2030, 1, 7, 12, 0, 0, 0, time.UTC)

func valid() Fields {
	return Fields{
		Name: "n", Goal: "cpm", GoalPriceMicros: 1, MaxBidMicros: 1, DailyBudgetMicros: 1, Pacing: "even",
		StartsAt: start,
	}
}

func TestFields(t *testing.T) {
	ok := []func(*Fields){
		func(*Fields) {},
		func(f *Fields) { f.Goal = "cpc" },
		func(f *Fields) { f.Goal = "cpa" },
		func(f *Fields) {
			f.DailyBudgetMicros, f.TotalBudgetMicros = MaxBudgetMicros, ptr(int64(MaxBudgetMicros))
		},
		func(f *Fields) { f.GoalPriceMicros, f.MaxBidMicros = MaxPriceMicros, MaxPriceMicros },
		func(f *Fields) { f.FreqCount, f.FreqHours = ptr(int32(1)), ptr(int32(1)) },
		func(f *Fields) { f.FreqCount, f.FreqHours = ptr(int32(100)), ptr(int32(168)) },
		func(f *Fields) { f.EndsAt = ptr(start.Add(time.Millisecond)) },
		func(f *Fields) {
			f.Targeting = Targeting{
				Regions: []string{"R12", "RU-MOW"}, DeviceTypes: []uint32{1, 8}, OS: []string{"Windows Phone"},
				Languages: []string{"ru", "RUS"}, IABCategories: []string{"IAB1", "IAB26-4"}, ExchangeIDs: []uint32{1, 2},
				Hours: []uint32{0, 167}, DomainsAllow: []string{"d12.example", "xn--p1ai.ru"},
				DomainsDeny: []string{"a_b.example"}, SegmentsAny: []uint32{1}, SegmentsNone: []uint32{2},
			}
		},
	}
	for i, change := range ok {
		f := valid()
		change(&f)
		f.Normalize()
		if err := f.Validate([]uint32{1, 2}); err != nil {
			t.Errorf("valid %d: %v", i, err)
		}
	}

	bad := []struct {
		field  string
		change func(*Fields)
	}{
		{"name", func(f *Fields) { f.Name = "" }},
		{"name", func(f *Fields) { f.Name = "  " }},
		{"name", func(f *Fields) { f.Name = "a\x00b" }},
		{"name", func(f *Fields) { f.Name = strings.Repeat("я", 201) }},
		{"goal", func(f *Fields) { f.Goal = "CPM" }},
		{"goal", func(f *Fields) { f.Goal = "" }},
		{"goal_price_micros", func(f *Fields) { f.GoalPriceMicros = 0 }},
		{"max_bid_micros", func(f *Fields) { f.MaxBidMicros = -1 }},
		{"max_bid_micros", func(f *Fields) { f.MaxBidMicros = MaxPriceMicros + 1 }},
		{"goal_price_micros", func(f *Fields) { f.GoalPriceMicros = MaxPriceMicros + 1 }},
		{"daily_budget_micros", func(f *Fields) { f.DailyBudgetMicros = 0 }},
		{"daily_budget_micros", func(f *Fields) { f.DailyBudgetMicros = MaxBudgetMicros + 1 }},
		{"total_budget_micros", func(f *Fields) { f.TotalBudgetMicros = ptr(int64(0)) }},
		{"total_budget_micros", func(f *Fields) { f.TotalBudgetMicros = ptr(int64(MaxBudgetMicros + 1)) }},
		{"pacing", func(f *Fields) { f.Pacing = "fast" }},
		{"freq_count", func(f *Fields) { f.FreqCount = ptr(int32(1)) }},
		{"freq_count", func(f *Fields) { f.FreqHours = ptr(int32(1)) }},
		{"freq_count", func(f *Fields) { f.FreqCount, f.FreqHours = ptr(int32(0)), ptr(int32(1)) }},
		{"freq_count", func(f *Fields) { f.FreqCount, f.FreqHours = ptr(int32(101)), ptr(int32(1)) }},
		{"freq_hours", func(f *Fields) { f.FreqCount, f.FreqHours = ptr(int32(1)), ptr(int32(2)) }},
		{"starts_at", func(f *Fields) { f.StartsAt = time.Time{} }},
		{"starts_at", func(f *Fields) { f.StartsAt = time.Unix(0, 0) }},
		{"ends_at", func(f *Fields) { f.EndsAt = ptr(start) }},
		// The same millisecond.
		{"ends_at", func(f *Fields) { f.EndsAt = ptr(start.Add(time.Microsecond)) }},
		{"ends_at", func(f *Fields) { f.EndsAt = ptr(start.AddDate(8000, 0, 0)) }},
		{"targeting.regions", func(f *Fields) { f.Targeting.Regions = []string{""} }},
		{"targeting.regions", func(f *Fields) { f.Targeting.Regions = []string{"R 1"} }},
		{"targeting.device_types", func(f *Fields) { f.Targeting.DeviceTypes = []uint32{0} }},
		{"targeting.device_types", func(f *Fields) { f.Targeting.DeviceTypes = []uint32{9} }},
		{"targeting.os", func(f *Fields) { f.Targeting.OS = []string{""} }},
		{"targeting.os", func(f *Fields) { f.Targeting.OS = []string{" iOS"} }},
		{"targeting.languages", func(f *Fields) { f.Targeting.Languages = []string{"ru-RU"} }},
		{"targeting.iab_categories", func(f *Fields) { f.Targeting.IABCategories = []string{"iab1"} }},
		{"targeting.iab_categories", func(f *Fields) { f.Targeting.IABCategories = []string{"IAB1-"} }},
		{"targeting.iab_categories", func(f *Fields) { f.Targeting.IABCategories = []string{"IAB0"} }},
		{"targeting.exchange_ids", func(f *Fields) { f.Targeting.ExchangeIDs = []uint32{3} }},
		{"targeting.hours", func(f *Fields) { f.Targeting.Hours = []uint32{168} }},
		{"targeting.domains_allow", func(f *Fields) { f.Targeting.DomainsAllow = []string{""} }},
		{"targeting.domains_allow", func(f *Fields) { f.Targeting.DomainsAllow = []string{"https://a.example"} }},
		{"targeting.domains_deny", func(f *Fields) { f.Targeting.DomainsDeny = []string{"a.example/"} }},
		{"targeting.domains_deny", func(f *Fields) { f.Targeting.DomainsDeny = []string{"localhost"} }},
		{"targeting.domains_deny", func(f *Fields) { f.Targeting.DomainsDeny = []string{"пример.рф"} }},
	}
	for i, tt := range bad {
		f := valid()
		tt.change(&f)
		f.Normalize()
		var wrong *Invalid
		if err := f.Validate([]uint32{1, 2}); !errors.As(err, &wrong) || wrong.Field != tt.field {
			t.Errorf("case %d: got %v, want an error of %s", i, err, tt.field)
		}
	}
}

func TestNormalize(t *testing.T) {
	f := valid()
	f.Pacing = ""
	f.StartsAt = start.Add(1999 * time.Microsecond).In(time.FixedZone("x", 3600))
	f.EndsAt = ptr(start.Add(time.Hour + 999*time.Nanosecond))
	f.Targeting.DomainsAllow = []string{"A.Example"}
	f.Targeting.OS = []string{"iOS"}
	f.Normalize()
	if f.Pacing != "even" || f.StartsAt != start.Add(time.Millisecond) || *f.EndsAt != start.Add(time.Hour) ||
		f.Targeting.DomainsAllow[0] != "a.example" || f.Targeting.OS[0] != "iOS" {
		t.Errorf("got %+v", f)
	}
}

func TestTimezone(t *testing.T) {
	for _, name := range []string{"Europe/Moscow", "Asia/Kolkata", "UTC", "America/Argentina/Ushuaia", "Etc/GMT+3"} {
		if err := CheckTimezone(name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, name := range []string{
		"", "Local", "localtime", "posixrules", "Factory", "posix/Europe/Moscow", "right/Europe/Moscow",
		"Mars/Olympus", "../Europe/Moscow", "/etc/localtime", "Europe//Moscow", "./UTC",
	} {
		if err := CheckTimezone(name); err == nil {
			t.Errorf("%q is accepted", name)
		}
	}
}

func TestCreative(t *testing.T) {
	ok := CreativeFields{
		Width: 1, Height: 10000, ImageURL: "https://c.example/a.jpg?x=1", LandingURL: "https://a.example",
		ADomain: "A.example",
	}
	got := ok
	got.Normalize()
	if err := got.Validate(); err != nil || got.ADomain != "a.example" || got.IABCategories == nil {
		t.Fatalf("%v %+v", err, got)
	}
	for field, change := range map[string]func(*CreativeFields){
		"width":          func(c *CreativeFields) { c.Width = 0 },
		"height":         func(c *CreativeFields) { c.Height = 10001 },
		"image_url":      func(c *CreativeFields) { c.ImageURL = "http://c.example/a.jpg" },
		"landing_url":    func(c *CreativeFields) { c.LandingURL = "https://" },
		"adomain":        func(c *CreativeFields) { c.ADomain = "a.example:443" },
		"iab_categories": func(c *CreativeFields) { c.IABCategories = []string{"sport"} },
		"erid":           func(c *CreativeFields) { c.ERID = strings.Repeat("e", 129) },
	} {
		c := ok
		change(&c)
		c.Normalize()
		var wrong *Invalid
		if err := c.Validate(); !errors.As(err, &wrong) || wrong.Field != field {
			t.Errorf("%s: got %v", field, err)
		}
	}
	many := ok
	many.IABCategories = slices.Repeat([]string{"IAB1"}, maxCategories)
	many.Normalize()
	if err := many.Validate(); err != nil {
		t.Errorf("%d categories: %v", maxCategories, err)
	}
	many.IABCategories = append(many.IABCategories, "IAB1")
	var wrong *Invalid
	if err := many.Validate(); !errors.As(err, &wrong) || wrong.Field != "iab_categories" {
		t.Errorf("one category too many: %v", err)
	}
	for _, url := range []string{
		"HTTPS://c.example", "https://user@c.example", "https://c.example/a b", "https:///path",
		"https://c.example/" + strings.Repeat("a", maxURLBytes),
	} {
		c := ok
		c.ImageURL = url
		c.Normalize()
		if c.Validate() == nil {
			t.Errorf("%.40q is accepted", url)
		}
	}
}

// Every value goes to its own field of the message, and only approved creatives
// go at all.
func TestProto(t *testing.T) {
	r := Record{
		Campaign: Campaign{
			ID: 1, AdvertiserID: 2, Status: Active, Version: 3,
			Fields: Fields{
				Name: "n", Goal: "cpa", GoalPriceMicros: 4, MaxBidMicros: 5, DailyBudgetMicros: 6,
				TotalBudgetMicros: ptr(int64(7)), Pacing: "asap", FreqCount: ptr(int32(8)), FreqHours: ptr(int32(24)),
				StartsAt: time.UnixMilli(9), EndsAt: ptr(time.UnixMilli(10)),
				Targeting: Targeting{
					Regions: []string{"r"}, DeviceTypes: []uint32{2}, OS: []string{"o"}, Languages: []string{"l"},
					IABCategories: []string{"c"}, ExchangeIDs: []uint32{11}, Hours: []uint32{12},
					DomainsAllow: []string{"a"}, DomainsDeny: []string{"d"},
					SegmentsAny: []uint32{13}, SegmentsNone: []uint32{14},
				},
			},
			Creatives: []Creative{
				{ID: 20, Moderation: Pending},
				{ID: 21, Moderation: Approved, CreativeFields: CreativeFields{
					Width: 300, Height: 250, ImageURL: "i", LandingURL: "u", ADomain: "ad",
					IABCategories: []string{"IAB1"}, ERID: "e",
				}},
				{ID: 22, Moderation: Rejected},
			},
		},
		Timezone: "Asia/Kolkata", AdvertiserStatus: "active",
	}
	want := &dspv1.Campaign{
		Id: 1, AdvertiserId: 2, Active: true, Goal: dspv1.Goal_GOAL_CPA, GoalPriceMicros: 4, MaxBidMicros: 5,
		DailyBudgetMicros: 6, TotalBudgetMicros: 7, StartsMs: 9, EndsMs: 10, FreqCount: 8, FreqHours: 24,
		Timezone: "Asia/Kolkata", PacingAsap: true, Version: 3,
		Targeting: &dspv1.Targeting{
			Regions: []string{"r"}, DeviceTypes: []uint32{2}, Os: []string{"o"}, Languages: []string{"l"},
			IabCategories: []string{"c"}, ExchangeIds: []uint32{11}, Hours: []uint32{12},
			DomainsAllow: []string{"a"}, DomainsDeny: []string{"d"},
			SegmentsAny: []uint32{13}, SegmentsNone: []uint32{14},
		},
		Creatives: []*dspv1.Creative{{
			Id: 21, Width: 300, Height: 250, ImageUrl: "i", LandingUrl: "u", Adomain: "ad",
			IabCategories: []string{"IAB1"}, Erid: "e",
		}},
	}
	if got := r.Proto(); !proto.Equal(got, want) {
		t.Errorf("got %v\nwant %v", got, want)
	}

	for name, change := range map[string]func(*Record){
		"draft":              func(r *Record) { r.Status = Draft },
		"paused":             func(r *Record) { r.Status = Paused },
		"archived":           func(r *Record) { r.Status = Archived },
		"paused advertiser":  func(r *Record) { r.AdvertiserStatus = "paused" },
		"blocked advertiser": func(r *Record) { r.AdvertiserStatus = "blocked" },
		"nothing approved":   func(r *Record) { r.Creatives = r.Creatives[:1] },
	} {
		c := r
		change(&c)
		if p := c.Proto(); p.Active || p.Version != 3 {
			t.Errorf("%s: active %v, version %d", name, p.Active, p.Version)
		}
	}

	r.TotalBudgetMicros, r.EndsAt, r.FreqCount, r.FreqHours, r.Pacing = nil, nil, nil, nil, PacingEven
	if p := r.Proto(); p.TotalBudgetMicros != 0 || p.EndsMs != 0 || p.FreqCount != 0 || p.FreqHours != 0 || p.PacingAsap {
		t.Errorf("got %v", p)
	}
}
