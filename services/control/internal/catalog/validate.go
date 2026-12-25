package catalog

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"dsp-lab/platform/bizclock"
)

const (
	// MaxBudgetMicros is what lab sets when a budget does not limit (TZ 7.3).
	MaxBudgetMicros = 1_000_000_000_000_000
	// MaxPriceMicros bounds goal_price_micros and max_bid_micros.
	MaxPriceMicros = MaxBudgetMicros
	// MaxCreatives of one campaign and maxCategories of one creative keep the
	// message of a campaign below what Kafka takes.
	MaxCreatives  = 100
	maxCategories = 20

	maxNameRunes   = 200
	maxURLBytes    = 2048
	maxERIDBytes   = 128
	maxDomainBytes = 253
	maxSide        = 10000 // of a creative, as the database has it
	hoursInWeek    = 7 * 24
)

// Invalid is a value that cannot be saved. Its texts never quote the value.
type Invalid struct{ Field, Reason string }

func (e *Invalid) Error() string { return e.Field + ": " + e.Reason }

func invalid(field, format string, args ...any) error {
	return &Invalid{field, fmt.Sprintf(format, args...)}
}

// The forms the bidder compares with a bid request.
var (
	regionForm   = regexp.MustCompile(`^[A-Za-z0-9-]{1,32}$`)
	languageForm = regexp.MustCompile(`^[A-Za-z]{2,3}$`)
	categoryForm = regexp.MustCompile(`^IAB[1-9][0-9]?(-[1-9][0-9]?)?$`)
	domainForm   = regexp.MustCompile(`^([a-z0-9_]([a-z0-9_-]{0,61}[a-z0-9_])?\.)+[a-z0-9_]([a-z0-9_-]{0,61}[a-z0-9_])?$`)
	zoneForm     = regexp.MustCompile(`^[A-Za-z0-9_+-]+(/[A-Za-z0-9_+-]+)*$`)
)

// CheckName checks the name of an advertiser, a campaign or a segment.
func CheckName(field, name string) error {
	if strings.TrimSpace(name) == "" || utf8.RuneCountInString(name) > maxNameRunes ||
		strings.ContainsFunc(name, unicode.IsControl) {
		return invalid(field, "want 1 to %d characters without control ones", maxNameRunes)
	}
	return nil
}

// CheckTimezone accepts the names of IANA that every program of the system reads
// the same way.
func CheckTimezone(name string) error {
	// "right/" counts leap seconds, "posix/" repeats the plain names, the last
	// two are service files of the zone database.
	bad := !zoneForm.MatchString(name) || name == "posixrules" || name == "Factory" ||
		strings.HasPrefix(name, "posix/") || strings.HasPrefix(name, "right/")
	if !bad {
		_, err := bizclock.LoadLocation(name)
		bad = err != nil
	}
	if bad {
		return invalid("timezone", "want the IANA name of a time zone")
	}
	return nil
}

// Normalize brings the values to the form they are saved in: times in whole
// milliseconds of UTC, as the message has them, domains in lower case and the
// default pacing.
func (f *Fields) Normalize() {
	f.StartsAt = milli(f.StartsAt)
	if f.EndsAt != nil {
		end := milli(*f.EndsAt)
		f.EndsAt = &end
	}
	if f.Pacing == "" {
		f.Pacing = PacingEven
	}
	lower(f.Targeting.DomainsAllow)
	lower(f.Targeting.DomainsDeny)
}

func milli(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.Truncate(time.Millisecond).UTC()
}

func lower(list []string) {
	for i, s := range list {
		list[i] = strings.ToLower(s)
	}
}

// Validate checks normalized fields; exchanges are the numbers of
// configs/exchanges.yaml. Whether the segments exist is not checked here.
func (f *Fields) Validate(exchanges []uint32) error {
	if err := CheckName("name", f.Name); err != nil {
		return err
	}
	if _, ok := goals[f.Goal]; !ok {
		return invalid("goal", "want cpm, cpc or cpa")
	}
	if f.GoalPriceMicros <= 0 || f.GoalPriceMicros > MaxPriceMicros {
		return invalid("goal_price_micros", "want from 1 to %d", int64(MaxPriceMicros))
	}
	if f.MaxBidMicros <= 0 || f.MaxBidMicros > MaxPriceMicros {
		return invalid("max_bid_micros", "want from 1 to %d", int64(MaxPriceMicros))
	}
	if f.DailyBudgetMicros <= 0 || f.DailyBudgetMicros > MaxBudgetMicros {
		return invalid("daily_budget_micros", "want from 1 to %d", int64(MaxBudgetMicros))
	}
	if b := f.TotalBudgetMicros; b != nil && (*b <= 0 || *b > MaxBudgetMicros) {
		return invalid("total_budget_micros", "want from 1 to %d or null", int64(MaxBudgetMicros))
	}
	if f.Pacing != PacingEven && f.Pacing != PacingAsap {
		return invalid("pacing", "want even or asap")
	}
	if (f.FreqCount == nil) != (f.FreqHours == nil) {
		return invalid("freq_count", "freq_count and freq_hours are set only together")
	}
	if f.FreqCount != nil && (*f.FreqCount < 1 || *f.FreqCount > 100) {
		return invalid("freq_count", "want from 1 to 100")
	}
	if f.FreqHours != nil && !slices.Contains([]int32{1, 24, 168}, *f.FreqHours) {
		return invalid("freq_hours", "want 1, 24 or 168")
	}
	if !inRange(f.StartsAt) {
		return invalid("starts_at", "want a time from 1970 to 9999")
	}
	if f.EndsAt != nil && (!inRange(*f.EndsAt) || !f.EndsAt.After(f.StartsAt)) {
		return invalid("ends_at", "want a time after starts_at, up to 9999")
	}
	return f.Targeting.validate(exchanges)
}

// inRange keeps a time above the zero of the message, where 0 means "none".
func inRange(t time.Time) bool { return t.UnixMilli() > 0 && t.Year() <= 9999 }

func (t *Targeting) validate(exchanges []uint32) error {
	domain := func(s string) bool { return isDomain(s) }
	texts := []struct {
		field string
		list  []string
		ok    func(string) bool
	}{
		{"targeting.regions", t.Regions, regionForm.MatchString},
		// Any name of a system, compared without regard to case.
		{"targeting.os", t.OS, func(s string) bool {
			return s != "" && len(s) <= 64 && s == strings.TrimSpace(s) && !strings.ContainsFunc(s, unicode.IsControl)
		}},
		{"targeting.languages", t.Languages, languageForm.MatchString},
		{"targeting.iab_categories", t.IABCategories, categoryForm.MatchString},
		{"targeting.domains_allow", t.DomainsAllow, domain},
		{"targeting.domains_deny", t.DomainsDeny, domain},
	}
	for _, l := range texts {
		if slices.ContainsFunc(l.list, func(s string) bool { return !l.ok(s) }) {
			return invalid(l.field, "a value has a form the bidder does not understand")
		}
	}
	// Device types of OpenRTB: 1 to 8.
	if slices.ContainsFunc(t.DeviceTypes, func(d uint32) bool { return d < 1 || d > 8 }) {
		return invalid("targeting.device_types", "want codes from 1 to 8")
	}
	if slices.ContainsFunc(t.Hours, func(h uint32) bool { return h >= hoursInWeek }) {
		return invalid("targeting.hours", "want hours of a week from 0 to %d", hoursInWeek-1)
	}
	if slices.ContainsFunc(t.ExchangeIDs, func(id uint32) bool { return !slices.Contains(exchanges, id) }) {
		return invalid("targeting.exchange_ids", "unknown exchange")
	}
	return nil
}

func isDomain(s string) bool { return len(s) <= maxDomainBytes && domainForm.MatchString(s) }

// Normalize brings the values to the form they are saved in.
func (c *CreativeFields) Normalize() {
	c.ADomain = strings.ToLower(c.ADomain)
	if c.IABCategories == nil {
		c.IABCategories = []string{} // the column is not null
	}
}

// Validate checks normalized fields.
func (c *CreativeFields) Validate() error {
	if c.Width < 1 || c.Width > maxSide {
		return invalid("width", "want from 1 to %d", maxSide)
	}
	if c.Height < 1 || c.Height > maxSide {
		return invalid("height", "want from 1 to %d", maxSide)
	}
	if !isHTTPS(c.ImageURL) {
		return invalid("image_url", "want an https address")
	}
	if !isHTTPS(c.LandingURL) {
		return invalid("landing_url", "want an https address")
	}
	if !isDomain(c.ADomain) {
		return invalid("adomain", "want a domain name")
	}
	if len(c.IABCategories) > maxCategories {
		return invalid("iab_categories", "want at most %d", maxCategories)
	}
	if slices.ContainsFunc(c.IABCategories, func(s string) bool { return !categoryForm.MatchString(s) }) {
		return invalid("iab_categories", "want IAB<n> or IAB<n>-<m>")
	}
	if len(c.ERID) > maxERIDBytes || strings.ContainsFunc(c.ERID, unicode.IsControl) {
		return invalid("erid", "want up to %d bytes without control characters", maxERIDBytes)
	}
	return nil
}

func isHTTPS(s string) bool {
	if len(s) > maxURLBytes || !strings.HasPrefix(s, "https://") ||
		strings.ContainsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return false
	}
	u, err := url.Parse(s)
	return err == nil && u.Hostname() != "" && u.User == nil
}
