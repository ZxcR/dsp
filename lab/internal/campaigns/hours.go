package campaigns

import "time"

// HourOfWeek is the index of Targeting.hours of the moment in the timezone of
// the client: 0 is Monday 00:00, 167 is Sunday 23:00
// (docs/decisions/011-owner-decisions-stage-1.md, item 10).
func HourOfWeek(at time.Time, loc *time.Location) int {
	local := at.In(loc)
	day := (int(local.Weekday()) + 6) % 7 // time.Monday is 1
	return day*24 + local.Hour()
}
