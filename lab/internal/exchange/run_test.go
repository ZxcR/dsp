package exchange

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dsp-lab/lab/internal/answer"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/truth"
	"dsp-lab/platform/money"
)

func within(t *testing.T, what string, got int64, want, slack time.Duration) {
	t.Helper()
	d := time.Duration(got) * time.Microsecond
	if d < want-slack || d > want+slack {
		t.Errorf("%s is %v, want %v", what, d, want)
	}
}

// The bidder answers 2 % of the requests after 200 ms: the report shows it.
func TestSlowAnswersAreNotHidden(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{do: func(q *asked, n int, _ time.Duration) behaviour {
			out := behaviour{body: bidFor(q, "100")}
			if n%50 == 7 {
				out.delay = 200 * time.Millisecond
			}
			return out
		}}
		s := &table{}
		res := do(t, config(f, b, s), steady())
		if !res.Valid || res.State != StateDone {
			t.Fatal(res.State, res.InvalidReasons, res.Error)
		}
		within(t, "p99", res.Total.P99Us, 200*time.Millisecond, 2*time.Millisecond)
		within(t, "p50", res.Total.P50Us, 0, time.Millisecond)
		share := float64(res.Total.Late) / float64(res.Total.Sent)
		if share < 0.015 || share > 0.025 || res.Total.Timeout != res.Total.Late || res.Total.Invalid != 0 {
			t.Errorf("late %d of %d, timeouts %d", res.Total.Late, res.Total.Sent, res.Total.Timeout)
		}
		// About 200 rps in the 10 measured seconds, after 2 s of warm-up.
		if res.Total.Sent < 1800 || res.Total.Sent > 2200 || res.Warmup.Sent < 300 || len(res.Seconds) != 12 {
			t.Error("sent", res.Total.Sent, res.Warmup.Sent, len(res.Seconds))
		}
		timeouts := uint64(0)
		for _, r := range s.sorted("1") {
			if r.Outcome == truth.Timeout {
				timeouts++
				// A late answer keeps its bid and wins nothing.
				if r.LatencyUs < 200_000 || (r.CampaignID != 0 && r.BidPriceMicros != 100_000) || r.ClearPriceMicros != 0 {
					t.Fatalf("row %+v", r)
				}
			}
		}
		if timeouts != res.Total.Timeout {
			t.Error("timeouts in the table", timeouts)
		}
		if !slices.Equal(res.SkippedFaults, []string{"faults.dup_share", "faults.late_share"}) {
			t.Error(res.SkippedFaults)
		}
	})
}

// The bidder stands still for a second. The requests of that second are sent on
// time and their latency is counted from the schedule.
func TestFrozenBidder(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{start: time.Now(), do: func(_ *asked, _ int, since time.Duration) behaviour {
			if since >= 5*time.Second && since < 6*time.Second {
				return behaviour{delay: 6*time.Second - since}
			}
			return behaviour{}
		}}
		res := do(t, config(f, b, &table{}), steady())
		for _, sec := range res.Seconds {
			if sec.Sent < 150 || sec.Sent > 250 || sec.Lagged != 0 {
				t.Errorf("second %d: sent %d, lagged %d", sec.Second, sec.Sent, sec.Lagged)
			}
			if sec.Second == 5 {
				within(t, "p50 of the frozen second", sec.P50Us, 500*time.Millisecond, 100*time.Millisecond)
				within(t, "p99 of the frozen second", sec.P99Us, 990*time.Millisecond, 30*time.Millisecond)
				if sec.Late < sec.Sent*8/10 || sec.Nobid+sec.Timeout != sec.Sent {
					t.Errorf("frozen: %+v", sec.Counts)
				}
			} else if sec.P99Us > 1000 || sec.Late != 0 {
				t.Errorf("second %d: p99 %d us", sec.Second, sec.P99Us)
			}
		}
	})
}

// The latency is from the schedule even when the request leaves late, and a
// generator that is behind makes the run invalid.
func TestGeneratorBehindSchedule(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		start := time.Now()
		cfg := config(f, &bidder{}, &table{})
		// The process is frozen for 20 ms every half a second.
		cfg.Now = func() time.Time {
			now := time.Now()
			return now.Add(now.Sub(start) / (500 * time.Millisecond) * 20 * time.Millisecond)
		}
		res := do(t, cfg, steady())
		if res.Valid || !strings.Contains(strings.Join(res.InvalidReasons, ";"), "behind its schedule") {
			t.Fatal(res.Valid, res.InvalidReasons)
		}
		if res.Total.LagShare <= 0.01 || res.Total.MaxLagUs < 15_000 || res.Total.MaxUs < res.Total.MaxLagUs {
			t.Errorf("%+v", res.Total)
		}
	})
}

// A phase is judged on its own: a generator that falls behind during a short
// spike is not hidden by the rest of the run.
func TestLagOfOnePhase(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		start := time.Now()
		cfg := config(f, &bidder{}, &table{})
		// One stall of 40 ms in the middle of the spike.
		cfg.Now = func() time.Time {
			now := time.Now()
			if now.Sub(start) >= 52_500*time.Millisecond {
				return now.Add(40 * time.Millisecond)
			}
			return now
		}
		res := do(t, cfg, Request{Run: 1, Scenario: "spike", Set: slices.Concat(small, []string{
			"warmup=2s", "duration=100s", "load.rps=200", "load.spike_at=50s", "load.spike_duration=1s",
		})})
		if res.Total.Lagged == 0 || res.Total.LagShare >= 0.01 {
			t.Fatal("the stall must be small for the whole run", res.Total.Lagged, res.Total.LagShare)
		}
		if res.Valid || len(res.InvalidReasons) != 1 || !strings.Contains(res.InvalidReasons[0], "in spike") {
			t.Error(res.Valid, res.InvalidReasons)
		}
		if len(res.Segs) != 4 || res.Segs[2].Name != "spike" || res.Segs[2].LagShare <= 0.01 {
			t.Errorf("%+v", res.Segs)
		}
	})
}

func ramp() Request {
	return Request{Run: 3, Scenario: "ramp", Set: slices.Concat(small, []string{
		"warmup=2s", "load.start_rps=100", "load.step_rps=100", "load.step_duration=5s",
	})}
}

// The steps go up until the first one that breaks a limit, here the third one.
func TestRampStopsAtBidderLimit(t *testing.T) {
	for name, slow := range map[string]behaviour{
		"p99":     {delay: 60 * time.Millisecond},
		"timeout": {delay: 150 * time.Millisecond},
		"hang":    {hang: true},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T, f *settings.Files) {
				b := &bidder{start: time.Now(), do: func(_ *asked, n int, since time.Duration) behaviour {
					if since >= 12*time.Second && n%20 == 0 { // 5 % of the third step on
						return slow
					}
					return behaviour{}
				}}
				res := do(t, config(f, b, &table{}), ramp())
				if res.Ramp == nil || *res.Ramp != (Ramp{LastOKRPS: 200, LastOKValid: true, StoppedBy: VerdictBidder, StoppedRPS: 300}) {
					t.Fatalf("%+v", res.Ramp)
				}
				if !res.Valid || res.Stopped {
					t.Error(res.InvalidReasons, res.Stopped)
				}
				var verdicts []string
				for _, s := range res.Segs {
					verdicts = append(verdicts, s.Verdict)
				}
				// The warm-up, three steps and the few requests of the fourth
				// that left before the verdict of the third.
				if !slices.Equal(verdicts, []string{"", VerdictOK, VerdictOK, VerdictBidder, ""}) {
					t.Fatalf("%q", verdicts)
				}
				if last := res.Segs[4]; last.Sent > 100 || res.Segs[3].Sent < 1300 {
					t.Error("sent", res.Segs[3].Sent, last.Sent)
				}
				if res.Truth.InTable != res.Total.Sent {
					t.Error("rows", res.Truth.InTable, res.Total.Sent)
				}
			})
		})
	}
}

// The same steps with a generator that cannot keep up from the third one. It is
// never taken for a limit of the bidder: the verdict is the generator if what
// left on time was within the limits, else nobody can be named.
func TestRampStopsAtGeneratorLimit(t *testing.T) {
	// Every half a second the process stands still for 30 ms: some requests are
	// late. Every 41 ms for 40 ms: nearly all are.
	some, nearlyAll := [2]time.Duration{500, 30}, [2]time.Duration{41, 40}
	late := func(lag time.Duration) bool { return lag > lagLimit+time.Millisecond }
	// after is how long the bidder takes from the third step on.
	for name, tc := range map[string]struct {
		stall   [2]time.Duration // ms
		verdict string
		after   func(n int, lag time.Duration) behaviour
	}{
		"fast bidder": {some, VerdictGenerator, func(int, time.Duration) behaviour { return behaviour{} }},
		"only the lagged are late": {some, VerdictGenerator, func(_ int, lag time.Duration) behaviour {
			if late(lag) {
				return behaviour{delay: 150 * time.Millisecond}
			}
			return behaviour{}
		}},
		"only the lagged are above p99": {some, VerdictGenerator, func(_ int, lag time.Duration) behaviour {
			if late(lag) {
				return behaviour{delay: 60 * time.Millisecond}
			}
			return behaviour{}
		}},
		"those on time are above p99 too": {some, VerdictUnclear, func(n int, _ time.Duration) behaviour {
			if n%20 == 0 {
				return behaviour{delay: 60 * time.Millisecond}
			}
			return behaviour{}
		}},
		// A generator that is overloaded reads late whatever it sends.
		"everything is read late": {some, VerdictUnclear, func(int, time.Duration) behaviour {
			return behaviour{delay: 150 * time.Millisecond}
		}},
		"nearly all lag, the few on time are late": {nearlyAll, VerdictUnclear, func(_ int, lag time.Duration) behaviour {
			if lag <= lagLimit {
				return behaviour{delay: 150 * time.Millisecond}
			}
			return behaviour{}
		}},
		"hung bidder": {some, VerdictUnclear, func(int, time.Duration) behaviour { return behaviour{hang: true} }},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T, f *settings.Files) {
				start := time.Now()
				clock := func() time.Time {
					now := time.Now()
					behind := max(0, now.Sub(start)-12*time.Second)
					return now.Add(behind / (tc.stall[0] * time.Millisecond) * tc.stall[1] * time.Millisecond)
				}
				b := &bidder{start: start, do: func(q *asked, n int, since time.Duration) behaviour {
					if since < 12*time.Second {
						return behaviour{}
					}
					return tc.after(n, clock().Sub(time.UnixMilli(q.Ext.SentMs)))
				}}
				cfg := config(f, b, &table{})
				cfg.Now = clock
				res := do(t, cfg, ramp())
				want := Ramp{LastOKRPS: 200, LastOKValid: true, StoppedBy: tc.verdict, StoppedRPS: 300}
				if res.Ramp == nil || *res.Ramp != want {
					t.Fatalf("%+v %+v", res.Ramp, res.Segs[3])
				}
				if res.Valid || !strings.Contains(strings.Join(res.InvalidReasons, ";"), "behind its schedule in step") {
					t.Error("a step where the generator was behind is valid", res.InvalidReasons)
				}
			})
		})
	}
}

func TestEveryInvalidAnswerIsCounted(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{do: func(q *asked, n int, _ time.Duration) behaviour {
			if q.Imp[0].Banner == nil {
				return behaviour{}
			}
			switch n % 10 {
			case 1:
				return behaviour{status: http.StatusInternalServerError}
			case 2: // echoes the number of the user
				return behaviour{body: []byte(strings.Replace(string(bidFor(q, "100")), q.ID, q.User.BuyerUID+"x", 1))}
			case 3:
				return behaviour{body: bidFor(q, "0.001")}
			case 4:
				return behaviour{body: make([]byte, maxAnswer+1)}
			case 5: // invalid and late at once
				return behaviour{status: http.StatusBadRequest, delay: time.Second}
			}
			return behaviour{body: bidFor(q, "100")}
		}}
		s := &table{}
		res := do(t, config(f, b, s), steady())
		rows := s.sorted("1")
		invalid := 0
		for _, r := range rows {
			if r.Outcome == truth.Invalid {
				invalid++
				if r.ClearPriceMicros != 0 || (r.BidID == truth.NoBidID) != (r.BidPriceMicros == 0) {
					t.Fatalf("row %+v", r)
				}
			}
		}
		if uint64(invalid) != res.Total.Invalid || invalid < len(rows)/4 || res.Total.Late == 0 {
			t.Error("invalid", invalid, res.Total.Invalid, "late", res.Total.Late, len(rows))
		}
		if len(res.Examples) != maxExamples {
			t.Fatal("examples", len(res.Examples))
		}
		reasons := map[answer.Reason]bool{}
		for _, e := range res.Examples {
			reasons[e.Reason] = true
			if strings.Contains(e.Body, fakeToken[:30]) || e.RequestID == "" || e.Exchange == "" {
				t.Errorf("example %+v", e)
			}
			for _, q := range b.seen {
				if q.User.BuyerUID != "" && strings.Contains(e.Body, q.User.BuyerUID) {
					t.Fatal("the number of a user is in an example")
				}
			}
		}
		for _, want := range []answer.Reason{answer.BadStatus, answer.BadID, answer.BelowFloor, answer.BadBody} {
			if !reasons[want] {
				t.Error("no example of", want)
			}
		}
	})
}

// The rows carry the truth and the outcome of the auction of TZ 7.2.
func TestAuctionRows(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		// Bids around the median of the others, some below the floor of 4 CPM.
		prices := []string{"10", "25", "35", "50", "80", "200"}
		b := &bidder{do: func(q *asked, n int, _ time.Duration) behaviour {
			floor, err := money.MicrosFromBidFloor(q.Imp[0].BidFloor.String())
			if err != nil {
				panic(err)
			}
			price := prices[n%len(prices)]
			if n%7 == 0 {
				price = q.Imp[0].BidFloor.String() // exactly the floor
			}
			if v, _ := money.MicrosFromBidFloor(price); v < floor {
				return behaviour{}
			}
			return behaviour{body: bidFor(q, price)}
		}}
		s := &table{}
		cfg := config(f, b, s)
		res := do(t, cfg, steady())
		asks := map[string]asked{}
		for _, q := range b.seen {
			asks[q.ID] = q
		}
		run, err := f.Resolve("steady", small)
		if err != nil {
			t.Fatal(err)
		}
		m, err := market.New(run.Traffic, 100)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]int{}
		for _, r := range s.sorted("1") {
			q := asks[r.RequestID]
			// The number of the request is in its id.
			seq, err := strconv.ParseUint(r.RequestID[16:], 16, 64)
			if err != nil {
				t.Fatal(err)
			}
			domain, err := strconv.Atoi(strings.TrimSuffix(q.Site.Domain[1:], ".example"))
			if err != nil {
				t.Fatal(err)
			}
			competitor, err := m.CompetitorBid(uint32(domain), seq)
			mu, sigma := m.Competitor(uint32(domain))
			floor, ferr := money.MicrosFromBidFloor(q.Imp[0].BidFloor.String())
			if err != nil || ferr != nil || r.CompetitorMicros != competitor || r.FloorMicros != floor ||
				r.CompetitorMu != float32(mu) || r.CompetitorSigma != float32(sigma) {
				t.Fatalf("truth of %+v: %d %d", r, competitor, floor)
			}
			want, clearing := truth.Nobid, int64(0)
			if r.BidPriceMicros > 0 {
				want = truth.Lost
				if r.BidPriceMicros > competitor && r.BidPriceMicros >= floor {
					want, clearing = truth.Won, r.BidPriceMicros
					if q.At == 2 {
						clearing = max(competitor, floor)
					}
				}
				if r.TrueCTR <= 0 || r.TrueCTR >= 1 || r.TrueCVR != float32(run.Traffic.BaseCVR) || r.CampaignID == 0 {
					t.Fatalf("truth of the bid %+v", r)
				}
			} else if r.TrueCTR != 0 || r.CampaignID != 0 || r.BidID != truth.NoBidID {
				t.Fatalf("no bid: %+v", r)
			}
			if r.Outcome != want || r.ClearPriceMicros != clearing || r.Billed+r.Clicked+r.Converted != 0 {
				t.Fatalf("outcome of %+v: want %s %d", r, want, clearing)
			}
			seen[want+strconv.Itoa(q.At)]++
		}
		for _, key := range []string{"won1", "won2", "lost1", "lost2", "nobid1"} {
			if seen[key] == 0 {
				t.Error("no row", key, seen)
			}
		}
		if res.Total.Won == 0 || res.Total.Won+res.Total.Lost+res.Total.Nobid != res.Total.Sent {
			t.Errorf("%+v", res.Total.Counts)
		}
	})
}

// outcome is a row without what a real clock would change.
func outcome(r truth.Row) truth.Row {
	r.SentAt, r.LatencyUs = time.Time{}, 0
	return r
}

func TestOneSeedOneRun(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		play := func(req Request) ([]asked, []truth.Row, time.Time) {
			b, s := &bidder{}, &table{}
			req.EpochMs = 1_893_499_200_000 // 2030-01-01 12:00
			// On a whole millisecond, so that sent_ms of two runs compare.
			<-time.After(time.Until(time.Now().Truncate(time.Millisecond).Add(time.Millisecond)))
			start := time.Now()
			do(t, config(f, b, s), req)
			slices.SortFunc(b.seen, func(x, y asked) int { return strings.Compare(x.ID, y.ID) })
			rows := s.sorted(strconv.FormatUint(req.Run, 10))
			for i := range rows {
				rows[i].SentAt = time.Time{}.Add(rows[i].SentAt.Sub(start))
			}
			return b.seen, rows, start
		}
		asks, rows, start := play(steady())
		again, rowsAgain, startAgain := play(steady())
		if len(asks) != len(again) || !slices.Equal(rows, rowsAgain) {
			t.Fatal("two runs of one seed differ", len(asks), len(again))
		}
		for i := range asks {
			x, y := asks[i], again[i]
			x.Ext.SentMs -= start.UnixMilli()
			y.Ext.SentMs -= startAgain.UnixMilli()
			if x.ID != y.ID || x.Ext.SentMs != y.Ext.SentMs ||
				x.body[:strings.Index(x.body, `"sent_ms"`)] != y.body[:strings.Index(y.body, `"sent_ms"`)] {
				t.Fatalf("request %d differs:\n%s\n%s", i, x.body, y.body)
			}
		}
		other := steady()
		other.Seed = 2
		_, rowsOther, _ := play(other)
		if slices.EqualFunc(rows, rowsOther, func(x, y truth.Row) bool { return outcome(x) == outcome(y) }) {
			t.Error("another seed gives the same run")
		}
		// Another run of the same seed: the same traffic under other ids.
		second := steady()
		second.Run = 2
		asksSecond, rowsSecond, _ := play(second)
		if len(rowsSecond) != len(rows) {
			t.Fatal(len(rowsSecond), len(rows))
		}
		ids := map[string]bool{}
		for _, q := range asks {
			ids[q.ID] = true
		}
		for _, q := range asksSecond {
			if ids[q.ID] {
				t.Fatal("two runs share the id of a request", q.ID)
			}
		}
		for i := range rows {
			if rows[i].CompetitorMicros != rowsSecond[i].CompetitorMicros || rows[i].Outcome != rowsSecond[i].Outcome {
				t.Fatal("the traffic depends on the number of the run")
			}
		}
	})
}

// A second run in one process starts from nothing.
func TestSecondRunInOneProcess(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		s := &table{}
		slow := true
		b := &bidder{do: func(q *asked, _ int, _ time.Duration) behaviour {
			if slow {
				return behaviour{status: 500, delay: time.Second}
			}
			return behaviour{body: bidFor(q, "100")}
		}}
		m := NewManager(t.Context(), config(f, b, s))
		defer m.Close()
		first := finish(t, m, steady())
		slow = false
		req := steady()
		req.Run = 2
		second := finish(t, m, req)
		if first.Total.Invalid == 0 || second.Total.Invalid != 0 || second.Total.Late != 0 || len(second.Examples) != 0 {
			t.Error(first.Total.Invalid, second.Total.Invalid, second.Total.Late, len(second.Examples))
		}
		if second.Total.Scheduled != first.Total.Scheduled || second.Truth.Added != second.Total.Sent || !second.Valid ||
			len(second.Seconds) != len(first.Seconds) || second.RunID != "2" {
			t.Error(second.Total.Scheduled, first.Total.Scheduled, second.Truth, second.InvalidReasons)
		}
		// A number that already has rows would mix two runs.
		third := finish(t, m, req)
		if third.State != StateFailed || !strings.Contains(third.Error, "already has") || third.Total.Sent != 0 || third.Valid {
			t.Error(third.State, third.Error, third.Total.Sent)
		}
	})
}

// Every request of the measurement has a row, whatever happens to the store.
func TestRowsAndStore(t *testing.T) {
	limits := truth.Limits{Batch: 100, Pending: 100_000, Flush: time.Second, Retry: time.Second, Timeout: time.Second}
	cases := []struct {
		name    string
		fail    func(n int) (lose, lie bool)
		pending int
		valid   bool
		all     bool
		problem string
	}{
		{name: "works", valid: true, all: true},
		{name: "down for a while", fail: func(n int) (bool, bool) { return n >= 3 && n < 8, false }, all: true,
			problem: "failed during the run"},
		{name: "stored but reported failed", fail: func(n int) (bool, bool) { return false, n == 3 }, all: true,
			problem: "failed during the run"},
		{name: "down for good", fail: func(n int) (bool, bool) { return n >= 3, false }, problem: "one row for each"},
		{name: "too much waits", fail: func(n int) (bool, bool) { return n < 8, false }, pending: 300,
			problem: "one row for each"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T, f *settings.Files) {
				s := &table{fail: tc.fail}
				cfg := config(f, &bidder{}, s)
				l := limits
				if tc.pending > 0 {
					l.Pending = tc.pending
				}
				cfg.Limits = &l
				res := do(t, cfg, steady())
				rows := s.sorted("1")
				if res.Truth.Added != res.Total.Sent || res.Truth.InTable != uint64(len(rows)) || !res.Truth.Counted {
					t.Fatalf("%+v, sent %d, rows %d", res.Truth, res.Total.Sent, len(rows))
				}
				if (uint64(len(rows)) == res.Total.Sent) != tc.all {
					t.Error("rows", len(rows), "of", res.Total.Sent)
				}
				if len(slices.CompactFunc(rows, func(a, b truth.Row) bool { return a.RequestID == b.RequestID })) !=
					int(res.Truth.InTable) {
					t.Error("a row is twice in the table")
				}
				if res.Valid != tc.valid || !strings.Contains(strings.Join(res.InvalidReasons, ";"), tc.problem) {
					t.Error(res.Valid, res.InvalidReasons)
				}
			})
		})
	}
}

func TestStopKeepsEveryRow(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		s := &table{}
		b := &bidder{do: func(q *asked, _ int, _ time.Duration) behaviour {
			return behaviour{body: bidFor(q, "100"), delay: 500 * time.Millisecond}
		}}
		m := NewManager(t.Context(), config(f, b, s))
		defer m.Close()
		if _, err := m.Result(); err == nil {
			t.Error("a result before any run")
		}
		if err := m.Start(steady()); err != nil {
			t.Fatal(err)
		}
		<-time.After(5 * time.Second)
		if st := m.Status(); st.State != StateRunning || st.Counts.Sent == 0 {
			t.Error(st)
		}
		if _, err := m.Result(); err == nil {
			t.Error("a result of a run that goes on")
		}
		if err := m.Start(steady()); err == nil {
			t.Error("two runs at once")
		}
		if err := m.Stop(); err != nil {
			t.Fatal(err)
		}
		if err := m.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		res, err := m.Result()
		if err != nil {
			t.Fatal(err)
		}
		// 3 s of measurement, and the answers on the way when it stopped.
		if !res.Stopped || res.State != StateDone || !res.Valid || res.Total.Sent < 450 || res.Total.Sent > 750 ||
			res.Total.Timeout != res.Total.Sent || res.Truth.InTable != res.Total.Sent {
			t.Errorf("%+v %+v %v", res.Total.Counts, res.Truth, res.InvalidReasons)
		}
	})
}

// A bidder that never answers: the wait ends after 5 s, the request is late and
// slow; above the bound of memory requests are not sent and that is told.
func TestHungBidder(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{do: func(*asked, int, time.Duration) behaviour { return behaviour{hang: true} }}
		s := &table{}
		res := do(t, config(f, b, s), steady())
		if res.Total.Errors != res.Total.Sent || res.Total.Late != res.Total.Sent || res.Total.Unsent != 0 || res.Valid {
			t.Errorf("%+v %v", res.Total.Counts, res.InvalidReasons)
		}
		within(t, "p50", res.Total.P50Us, waitLimit, 50*time.Millisecond)

		cfg := config(f, b, &table{})
		cfg.Inflight = 100
		res = do(t, cfg, steady())
		if res.Total.Unsent == 0 || res.Valid || res.Total.Sent+res.Total.Unsent != res.Total.Scheduled ||
			res.Truth.InTable != res.Total.Sent {
			t.Errorf("%+v %v", res.Total.Counts, res.InvalidReasons)
		}
	})
}

// The bound of the laboratory itself: of the requests to a bidder that hangs
// no more than it are ever waiting, and the rest make the run invalid.
func TestBoundOfWaitingRequests(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		start := time.Now()
		var atOnce atomic.Int64 // sent before the first wait is over
		b := &bidder{do: func(*asked, int, time.Duration) behaviour {
			if time.Since(start) < waitLimit {
				atOnce.Add(1)
			}
			return behaviour{hang: true}
		}}
		res := do(t, config(f, b, &table{}), steady("load.rps=2000", "duration=10s"))
		if got := atOnce.Load(); got != 8_000 {
			t.Error("waiting at once:", got)
		}
		if res.Total.Unsent == 0 || res.Valid {
			t.Errorf("%+v %v", res.Total.Counts, res.InvalidReasons)
		}
	})
}

// A connection that fails is not a fast answer.
func TestFailedConnection(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{do: func(*asked, int, time.Duration) behaviour { return behaviour{err: errDown} }}
		res := do(t, config(f, b, &table{}), steady())
		if res.Total.Timeout != res.Total.Sent || res.Total.Errors != res.Total.Sent ||
			res.Total.P50Us < waitLimit.Microseconds()*99/100 {
			t.Errorf("%+v p50 %d", res.Total.Counts, res.Total.P50Us)
		}
	})
}

func TestStartTime(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{}
		start := time.Now()
		req := steady()
		req.StartMs = start.Add(30 * time.Second).UnixMilli()
		res := do(t, config(f, b, &table{}), req)
		if res.StartMs != req.StartMs || res.Total.Lagged != 0 || b.seen[0].Ext.SentMs < req.StartMs {
			t.Error(res.StartMs, req.StartMs, res.Total.Lagged, b.seen[0].Ext.SentMs)
		}
		req.Run, req.StartMs = 2, start.UnixMilli()
		late := do(t, config(f, &bidder{}, &table{}), req)
		if late.State != StateFailed || late.Total.Sent != 0 || late.Valid {
			t.Error(late.State, late.Error)
		}
	})
}

// The business day of a run: the rate follows day_curve from the epoch.
func TestDayRun(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		req := Request{
			Run: 4, Scenario: "day", EpochMs: 1_893_456_000_000, // 2030-01-01 00:00
			Set: slices.Concat(small, []string{"duration=10m", "load.rps=10"}),
		}
		res := do(t, config(f, &bidder{}, &table{}), req)
		// Ten business hours of 10 s each, from midnight.
		curve := []float64{0.018, 0.012, 0.008, 0.007, 0.008, 0.013, 0.024, 0.036, 0.045, 0.051}
		for h, share := range curve {
			got := uint64(0)
			for _, sec := range res.Seconds[h*60 : (h+1)*60] {
				got += sec.Sent
			}
			want := 10 * 24 * share * 60
			if float64(got) < want*0.6-5 || float64(got) > want*1.4+5 {
				t.Errorf("hour %d: %d requests, want about %.0f", h, got, want)
			}
		}
		if res.TimeScale != 60 {
			t.Error(res.TimeScale)
		}
	})
}

func TestWrongRequests(t *testing.T) {
	f := files(t)
	cfg := config(f, &bidder{}, &table{})
	change := func(c func(r *Request)) Request {
		r := steady()
		c(&r)
		return r
	}
	for name, req := range map[string]Request{
		"no number":    change(func(r *Request) { r.Run = 0 }),
		"no scenario":  change(func(r *Request) { r.Scenario = "" }),
		"unknown":      change(func(r *Request) { r.Scenario = "none" }),
		"unknown key":  steady("load.nope=1"),
		"bad target":   change(func(r *Request) { r.Target = "bidder:8080" }),
		"scale":        change(func(r *Request) { r.TimeScale = -1 }),
		"spike is out": {Run: 1, Scenario: "spike", Set: []string{"duration=10s"}},
		// The scenario allows 3 hours at its own scale, not at that of the request.
		"too long": change(func(r *Request) {
			r.Set = append(r.Set, "duration=3h")
			r.TimeScale, r.EpochMs = 60, 1
		}),
	} {
		m := NewManager(t.Context(), cfg)
		if err := m.Start(req); err == nil {
			t.Error(name, "is accepted")
		}
		m.Close()
	}
}
