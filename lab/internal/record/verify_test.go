package record

import (
	"slices"
	"strings"
	"testing"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/truth"
)

func ptr(v float64) *float64 { return &v }

// good is a run that passes every check of steady.
func good() *Record {
	return &Record{
		RunID: "1", Run: 1, Scenario: "steady", Shape: "const", RPS: 100, Seed: 1,
		Verify: []string{"latency", "valid", "events"}, Limits: Limits{TimeoutShareMax: ptr(0.01), P99MsMax: ptr(45)},
		LogsSearched: true,
		Exchange: &exchange.Result{Total: exchange.Summary{
			Counts: exchange.Counts{Scheduled: 1000, Sent: 1000, Won: 800, Nobid: 200}, P99Us: 45_000,
		}},
		Truth:  &truth.Totals{Rows: 1000, Won: 800, SpendMicros: 1_234_567_890_123},
		Bidder: Bidder{CPUUsPerRequest: ptr(100)},
	}
}

// spiked is a run of spike that passes.
func spiked() *Record {
	r := good()
	r.Shape, r.Verify = "spike", []string{"valid"}
	r.Limits = Limits{LateAnswerShareMax: ptr(0.02), RecoverSMax: ptr(10)}
	second := func(i int) exchange.Second {
		return exchange.Second{Second: i, Summary: exchange.Summary{
			Counts: exchange.Counts{Sent: 100, Won: 90, Nobid: 10}, P99Us: 9_000,
		}}
	}
	part := func(name string, from, to float64, sent, late uint64) exchange.Segment {
		return exchange.Segment{Name: name, StartS: from, EndS: to, Summary: exchange.Summary{
			Counts: exchange.Counts{Sent: sent, Late: late, Nobid: sent / 10}, P99Us: 9_000,
		}}
	}
	r.Exchange.Segs = []exchange.Segment{part("before", 0, 10, 1000, 0), part("spike", 10, 20, 3000, 60), part("after", 20, 60, 4000, 0)}
	for i := range 60 {
		r.Exchange.Seconds = append(r.Exchange.Seconds, second(i))
	}
	return r
}

func TestPasses(t *testing.T) {
	for _, r := range []*Record{good(), spiked()} {
		checks := Verify(r, "")
		if !checks.Passed() {
			t.Fatalf("%+v", checks)
		}
	}
	// A check of a later stage is seen as skipped, not as passed.
	checks := Verify(good(), "")
	i := slices.IndexFunc(checks, func(c Check) bool { return c.Name == "events" })
	if checks[i].Status != Skipped || !strings.Contains(checks[i].Detail, "этапа 3") {
		t.Error(checks[i])
	}
	if !strings.Contains(Markdown(NewResult(good())), "| `events` | пропущена |") {
		t.Error("the report hides the skipped check")
	}
}

// Each violation on data spoiled in one place fails its check.
func TestViolations(t *testing.T) {
	for name, tc := range map[string]struct {
		base  func() *Record
		spoil func(r *Record)
		check string
	}{
		"timeouts":     {good, func(r *Record) { r.Exchange.Total.Late = 11 }, "latency"},
		"p99":          {good, func(r *Record) { r.Exchange.Total.P99Us = 45_001 }, "latency"},
		"no p99":       {good, func(r *Record) { r.Exchange.Total.P99Us = -1 }, "latency"},
		"nothing sent": {good, func(r *Record) { r.Exchange.Total.Sent = 0 }, "latency"},
		// Fast 204 to everything.
		"no bids, latency": {good, noBids, "latency"},
		"no bids, valid":   {good, noBids, "valid"},
		"no bids":          {good, noBids, CheckMeasurement},
		"invalid":          {good, func(r *Record) { r.Exchange.Total.Invalid = 1 }, "valid"},
		"invalid warmup":   {good, func(r *Record) { r.Exchange.Warmup.Invalid = 1 }, "valid"},
		"no requests":      {good, func(r *Record) { r.Exchange.Total.Sent = 0 }, "valid"},
		"no exchange":      {good, func(r *Record) { r.Exchange = nil }, "valid"},
		"reason":           {good, func(r *Record) { r.Invalid = []string{"swap"} }, CheckMeasurement},
		"empty run":        {good, func(r *Record) { r.Exchange.Total.Sent = 0 }, CheckMeasurement},
		"leak":             {good, func(r *Record) { r.Leaks = []Leak{{"bidder", "токен", 1}} }, CheckLogs},
		"logs not read":    {good, func(r *Record) { r.LogsSearched = false }, CheckLogs},
		"unknown check":    {good, func(r *Record) { r.Verify = append(r.Verify, "nonsense") }, "nonsense"},
		"late in spike":    {spiked, func(r *Record) { r.Exchange.Segs[1].Late = 61 }, "latency"},
		"no spike":         {spiked, func(r *Record) { r.Exchange.Segs = r.Exchange.Segs[:1] }, "latency"},
		"slow after spike": {spiked, func(r *Record) {
			for i := 20; i < 31; i++ {
				r.Exchange.Seconds[i].P99Us = 40_000
			}
		}, "latency"},
		"late after spike": {spiked, func(r *Record) {
			for i := 20; i < 31; i++ {
				r.Exchange.Seconds[i].Late = 2
			}
		}, "latency"},
		// Fast 204 of a bidder that still sheds is not normal.
		"sheds after spike": {spiked, func(r *Record) {
			for i := 20; i < 31; i++ {
				r.Exchange.Seconds[i].Won, r.Exchange.Seconds[i].Nobid = 80, 20
			}
		}, "latency"},
		"never back": {spiked, func(r *Record) {
			for i := 20; i < 60; i += 4 {
				r.Exchange.Seconds[i].Unsent = 1
			}
		}, "latency"},
	} {
		r := tc.base()
		tc.spoil(r)
		checks := Verify(r, "")
		i := slices.IndexFunc(checks, func(c Check) bool { return c.Name == tc.check })
		if i < 0 || checks[i].Status != Failed || checks.Passed() {
			t.Errorf("%s: %+v", name, checks)
		}
		if one := Verify(r, tc.check); len(one) != 1 || one.Passed() {
			t.Errorf("%s with --check: %+v", name, one)
		}
	}
	// A check that could not be done is no success.
	for _, only := range []string{"events", "pause"} {
		if Verify(good(), only).Passed() {
			t.Error(only)
		}
	}
	r := good()
	r.Limits = Limits{}
	if Verify(r, "latency").Passed() {
		t.Error("latency without limits")
	}
}

func noBids(r *Record) { r.Exchange.Total.Won, r.Exchange.Total.Nobid = 0, 1000 }

// A bid that lost the auction is a bid.
func TestLostBidsAreBids(t *testing.T) {
	r := good()
	r.Exchange.Total.Won, r.Exchange.Total.Lost = 0, 800
	if checks := Verify(r, ""); !checks.Passed() {
		t.Error(checks)
	}
}

// --check on an invalid run tells that it is invalid and fails, whatever the
// check says about the numbers.
func TestOneCheckOfAnInvalidRun(t *testing.T) {
	r := good()
	r.Invalid = []string{"swap"}
	for _, only := range []string{"latency", "valid", CheckLogs} {
		checks := Verify(r, only)
		if checks.Passed() || len(checks) != 2 || checks[0].Name != CheckMeasurement || checks[1].Name != only {
			t.Error(only, checks)
		}
	}
}

// Exactly the limit passes; a share that was not measured is no zero.
func TestShedLimit(t *testing.T) {
	r := good()
	r.Limits.ShedShareMax = ptr(MaxShedShare)
	for share, passes := range map[float64]bool{0.01: true, 0.0101: false} {
		r.Bidder.ShedShare = ptr(share)
		if got := Verify(r, "latency").Passed(); got != passes {
			t.Error(share, got)
		}
	}
	r.Bidder.ShedShare = nil
	if Verify(r, "latency").Passed() {
		t.Error("a share that was not measured passes")
	}
}

// The way back is counted from the end of the spike to the first of five normal
// seconds in a row.
func TestRecovery(t *testing.T) {
	r := spiked()
	for i := 20; i < 27; i++ {
		r.Exchange.Seconds[i].P99Us = 40_000
	}
	r.Exchange.Seconds[29].P99Us = 40_000 // only two quiet seconds before it
	got, ok := Spike(r.Exchange)
	if !ok || got.RecoverS == nil || *got.RecoverS != 10 {
		t.Fatalf("%+v", got)
	}
}

func TestRubles(t *testing.T) {
	for micros, want := range map[int64]string{
		0: "0.000000 ₽", 1: "0.000001 ₽", 42_700: "0.042700 ₽", -1_000_001: "-1.000001 ₽",
		9_223_372_036_854_775_807: "9223372036854.775807 ₽",
	} {
		if got := Rubles(micros); got != want {
			t.Error(micros, got)
		}
	}
	res := NewResult(good())
	if *res.SpendMicros != 1_234_567_890_123 || !strings.Contains(Markdown(res), "1234567.890123 ₽") {
		t.Error(Markdown(res))
	}
	r := good()
	r.Truth = nil
	if NewResult(r).SpendMicros != nil {
		t.Error("a spend that was not read is not zero")
	}
}

func TestRead(t *testing.T) {
	for _, id := range []string{"", ".", "..", "a/b"} {
		if _, err := Read(t.TempDir(), id); err == nil {
			t.Error(id)
		}
	}
}
