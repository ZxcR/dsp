package bizclock

import (
	"errors"
	"math"
	"testing"
	"time"
)

// manual is a source of ordinary time moved by the test.
type manual struct{ t time.Time }

func (m *manual) now() time.Time { return m.t }

func utc(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func zone(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func clock(t *testing.T, m *manual, s Settings) *Clock {
	t.Helper()
	c, err := New(m.now, s)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestZeroEpochIsOrdinaryTime(t *testing.T) {
	m := &manual{t: utc(t, "2026-12-23T10:20:30.123456789Z")}
	// Scale and start mean nothing without an epoch.
	for _, s := range []Settings{{}, {TimeScale: 1}, {TimeScale: 60, StartedMS: 5}, {TimeScale: -1}} {
		c := clock(t, m, s)
		if got := c.Now(); got != m.t {
			t.Errorf("settings %+v: %v, want %v", s, got, m.t)
		}
	}
}

func TestLabFormula(t *testing.T) {
	const epoch, started = 1798012800000, 1800000000000
	m := &manual{t: time.UnixMilli(started)}
	c := clock(t, m, Settings{EpochMS: epoch, StartedMS: started, TimeScale: 60})

	steps := []struct {
		after time.Duration // ordinary time since the start
		want  int64
	}{
		{0, epoch},
		{time.Millisecond, epoch + 60},
		{time.Millisecond + 999*time.Microsecond, epoch + 60}, // precision is 1 ms
		{24 * time.Minute, epoch + 24*3600*1000},              // a day in 24 minutes
		{-time.Second, epoch - 60000},
	}
	for _, step := range steps {
		m.t = time.UnixMilli(started).Add(step.after)
		if got := c.Now(); got.UnixMilli() != step.want || got.Nanosecond()%1e6 != 0 || got.Location() != time.UTC {
			t.Errorf("after %v: %v, want %d ms", step.after, got, step.want)
		}
	}
}

func TestOverflowStopsAtTheBorder(t *testing.T) {
	const started = 1800000000000
	m := &manual{t: time.UnixMilli(started + 1_000_000)}
	for _, scale := range []int64{math.MaxInt64, math.MaxInt64 / 1000, 1 << 40} {
		c := clock(t, m, Settings{EpochMS: 1, StartedMS: started, TimeScale: scale})
		if got := c.Now().UnixMilli(); got != maxMS {
			t.Errorf("scale %d ahead: %d", scale, got)
		}
		if got := c.At(time.UnixMilli(started - 1_000_000)).UnixMilli(); got != minMS {
			t.Errorf("scale %d behind: %d", scale, got)
		}
	}
	// The far end still has the form yyyymmdd in the zone furthest east.
	c := clock(t, m, Settings{EpochMS: maxMS, StartedMS: started, TimeScale: 1})
	if got := Day(c.Now(), zone(t, "Pacific/Kiritimati")); got != 99991231 {
		t.Errorf("day at the border: %d", got)
	}
}

func TestInvalidSettings(t *testing.T) {
	m := &manual{}
	for name, s := range map[string]Settings{
		"zero scale":        {EpochMS: 1, StartedMS: 1},
		"negative scale":    {EpochMS: 1, StartedMS: 1, TimeScale: -60},
		"negative epoch":    {EpochMS: -1, StartedMS: 1, TimeScale: 1},
		"huge epoch":        {EpochMS: math.MaxInt64, StartedMS: 1, TimeScale: 1},
		"no start":          {EpochMS: 1, TimeScale: 1},
		"negative start":    {EpochMS: 1, StartedMS: -1, TimeScale: 1},
		"huge start":        {EpochMS: 1, StartedMS: math.MaxInt64, TimeScale: 1},
		"most negative all": {EpochMS: math.MinInt64, StartedMS: math.MinInt64, TimeScale: math.MinInt64},
	} {
		if c, err := New(m.now, s); !errors.Is(err, ErrSettings) || c != nil {
			t.Errorf("%s: %v, %v", name, c, err)
		}
	}
	if _, err := New(nil, Settings{}); !errors.Is(err, ErrSettings) {
		t.Errorf("no source of time: %v", err)
	}
}

func TestBudgetDayAroundMidnight(t *testing.T) {
	tests := []struct {
		zone, at string
		want     uint32
	}{
		{"UTC", "2026-12-23T23:59:59.999Z", 20261223},
		{"UTC", "2026-12-24T00:00:00Z", 20261224},
		// East of UTC: the day starts before the UTC day.
		{"Europe/Moscow", "2026-12-23T20:59:59.999Z", 20261223},
		{"Europe/Moscow", "2026-12-23T21:00:00Z", 20261224},
		{"Asia/Kolkata", "2026-12-31T18:29:59.999Z", 20261231},
		{"Asia/Kolkata", "2026-12-31T18:30:00Z", 20270101},
		// West of UTC: the day starts after the UTC day.
		{"America/New_York", "2026-12-24T04:59:59.999Z", 20261223},
		{"America/New_York", "2026-12-24T05:00:00Z", 20261224},
		// Spring forward, a day of 23 hours.
		{"Europe/Berlin", "2026-03-28T22:59:59.999Z", 20260328},
		{"Europe/Berlin", "2026-03-28T23:00:00Z", 20260329},
		{"Europe/Berlin", "2026-03-29T21:59:59.999Z", 20260329},
		{"Europe/Berlin", "2026-03-29T22:00:00Z", 20260330},
		// Fall back, a day of 25 hours.
		{"Europe/Berlin", "2026-10-24T21:59:59.999Z", 20261024},
		{"Europe/Berlin", "2026-10-24T22:00:00Z", 20261025},
		{"Europe/Berlin", "2026-10-25T22:59:59.999Z", 20261025},
		{"Europe/Berlin", "2026-10-25T23:00:00Z", 20261026},
		// Cuba jumps from 00:00 to 01:00: the day has no midnight.
		{"America/Havana", "2026-03-08T04:59:59.999Z", 20260307},
		{"America/Havana", "2026-03-08T05:00:00Z", 20260308},
		// And back from 01:00 to 00:00: midnight happens twice.
		{"America/Havana", "2026-11-01T03:59:59.999Z", 20261031},
		{"America/Havana", "2026-11-01T04:00:00Z", 20261101},
		{"America/Havana", "2026-11-01T05:00:00Z", 20261101},
		// Chile goes back at 24:00: 23:00 to 24:00 happens twice.
		{"America/Santiago", "2026-04-05T02:59:59.999Z", 20260404},
		{"America/Santiago", "2026-04-05T03:00:00Z", 20260404},
		{"America/Santiago", "2026-04-05T03:59:59.999Z", 20260404},
		{"America/Santiago", "2026-04-05T04:00:00Z", 20260405},
	}
	for _, tt := range tests {
		if got := Day(utc(t, tt.at), zone(t, tt.zone)); got != tt.want {
			t.Errorf("%s in %s: day %d, want %d", tt.at, tt.zone, got, tt.want)
		}
	}
}

// The budget day follows business time, not ordinary time.
func TestBudgetDayOfAcceleratedClock(t *testing.T) {
	const started = 1800000000000
	epoch := utc(t, "2026-12-23T20:59:00Z").UnixMilli() // 23:59 in Moscow
	m := &manual{t: time.UnixMilli(started)}
	c := clock(t, m, Settings{EpochMS: epoch, StartedMS: started, TimeScale: 60})
	moscow := zone(t, "Europe/Moscow")

	m.t = m.t.Add(999 * time.Millisecond)
	if got := Day(c.Now(), moscow); got != 20261223 {
		t.Errorf("before midnight: %d", got)
	}
	m.t = m.t.Add(time.Millisecond)
	if got := Day(c.Now(), moscow); got != 20261224 {
		t.Errorf("at midnight: %d", got)
	}
}

func TestUnknownZone(t *testing.T) {
	for _, name := range []string{"", "Local", "localtime", "Mars/Olympus", "../etc/passwd", "+03:00"} {
		if loc, err := LoadLocation(name); !errors.Is(err, ErrZone) || loc != nil {
			t.Errorf("zone %q: %v, %v", name, loc, err)
		}
	}
}
