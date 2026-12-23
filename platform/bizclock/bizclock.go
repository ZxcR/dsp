// Package bizclock gives business time: the time of the budget day, targeting
// hour, pacing plan and frequency caps. Deadlines and leases use ordinary time
// and do not go through this package.
package bizclock

import (
	"errors"
	"fmt"
	"time"
)

// Settings are the lab settings that shift and speed up business time. The zero
// value means business time equals ordinary time.
type Settings struct {
	EpochMS   int64 // business time at the start of a run, 0 = ordinary time
	StartedMS int64 // ordinary time at the start of a run
	TimeScale int64 // business milliseconds per ordinary millisecond
}

// Business time of a run is kept in 1970..9999, so that a budget day always has
// the form yyyymmdd. 253402214400000 ms is 9999-12-31 00:00 UTC, a day short of
// the end of the year to leave room for time zones east of UTC.
const (
	minMS = 0
	maxMS = 253402214400000
)

// Errors of New and LoadLocation.
var (
	ErrSettings = errors.New("bizclock: invalid settings")
	ErrZone     = errors.New("bizclock: unknown time zone")
)

// Clock turns ordinary time into business time.
type Clock struct {
	now      func() time.Time
	settings Settings
}

// New returns a clock that reads ordinary time from now, usually time.Now.
//
// With a zero EpochMS the other settings are not used. Otherwise TimeScale and
// StartedMS must be positive.
func New(now func() time.Time, s Settings) (*Clock, error) {
	if now == nil {
		return nil, fmt.Errorf("%w: no source of time", ErrSettings)
	}
	if s.EpochMS != 0 {
		switch {
		case s.EpochMS < minMS || s.EpochMS > maxMS:
			return nil, fmt.Errorf("%w: epoch_ms is out of range", ErrSettings)
		case s.StartedMS <= 0 || s.StartedMS > maxMS:
			return nil, fmt.Errorf("%w: started_ms is out of range", ErrSettings)
		case s.TimeScale <= 0:
			return nil, fmt.Errorf("%w: time_scale must be positive", ErrSettings)
		}
	}
	return &Clock{now: now, settings: s}, nil
}

// Now returns the current business time.
func (c *Clock) Now() time.Time { return c.At(c.now()) }

// At returns the business time of the ordinary moment t:
//
//	epoch_ms + (t - started_ms) * time_scale
//
// With a zero EpochMS it returns t unchanged. Otherwise the formula works on
// whole milliseconds (t is truncated, so the step of business time is
// time_scale milliseconds), the result is in UTC, and a result outside
// 1970..9999 stops at the border instead of overflowing.
func (c *Clock) At(t time.Time) time.Time {
	s := c.settings
	if s.EpochMS == 0 {
		return t
	}
	elapsed := t.UnixMilli() - s.StartedMS
	var ms int64
	switch {
	case elapsed > (maxMS-s.EpochMS)/s.TimeScale:
		ms = maxMS
	case elapsed < (minMS-s.EpochMS)/s.TimeScale:
		ms = minMS
	default:
		ms = s.EpochMS + elapsed*s.TimeScale
	}
	return time.UnixMilli(ms).UTC()
}

// Day returns the budget day of the business time t: the date in the time zone
// of the advertiser as the number yyyymmdd.
func Day(t time.Time, zone *time.Location) uint32 {
	year, month, day := t.In(zone).Date()
	return uint32(year*10000 + int(month)*100 + day)
}

// LoadLocation returns the time zone of an advertiser by its IANA name. It
// rejects the names that time.LoadLocation resolves to UTC or to the zone of the
// machine without saying so.
func LoadLocation(name string) (*time.Location, error) {
	switch name {
	case "", "Local", "localtime":
		return nil, ErrZone
	}
	zone, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrZone, err)
	}
	return zone, nil
}
