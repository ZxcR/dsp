package exchange

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"dsp-lab/lab/internal/pool"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/truth"
	"dsp-lab/platform/money"
)

// A request that leaves late is counted at once, not when its answer comes.
func TestLaggedBeforeTheAnswer(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		start := time.Now()
		b := &bidder{do: func(*asked, int, time.Duration) behaviour { return behaviour{hang: true} }}
		cfg := config(f, b, &table{})
		cfg.Now = func() time.Time {
			now := time.Now()
			if now.Sub(start) >= 3*time.Second {
				return now.Add(40 * time.Millisecond)
			}
			return now
		}
		m := NewManager(t.Context(), cfg)
		defer m.Close()
		if err := m.Start(steady()); err != nil {
			t.Fatal(err)
		}
		<-time.After(4 * time.Second) // before the first wait ends
		if c := m.Status().Counts; c.Lagged == 0 || c.Errors != 0 {
			t.Errorf("%+v", c)
		}
	})
}

// The bidder answers nothing and the bound of requests is reached before the
// first step: none of its requests leaves, and that is not the generator.
func TestRampWithASilentBidderAtTheBound(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{do: func(*asked, int, time.Duration) behaviour { return behaviour{hang: true} }}
		cfg := config(f, b, &table{})
		cfg.Inflight = 100
		req := ramp()
		req.Set = append(req.Set, "load.step_duration=2s")
		res := do(t, cfg, req)
		if res.Ramp == nil || *res.Ramp != (Ramp{StoppedBy: VerdictBidder, StoppedRPS: 100}) {
			t.Fatalf("%+v %+v", res.Ramp, res.Segs)
		}
		if reasons := strings.Join(res.InvalidReasons, ";"); strings.Contains(reasons, "behind its schedule") {
			t.Error(reasons)
		}
	})
}

// The bidder falls silent at the third step. The requests of the fourth one that
// found no room before the verdict do not spoil the run.
func TestRampAfterTheStepThatStoppedIt(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{start: time.Now(), do: func(_ *asked, _ int, since time.Duration) behaviour {
			return behaviour{hang: since >= 12*time.Second}
		}}
		cfg := config(f, b, &table{})
		cfg.Inflight = 400
		res := do(t, cfg, ramp())
		if res.Ramp == nil || *res.Ramp != (Ramp{LastOKRPS: 200, LastOKValid: true, StoppedBy: VerdictBidder, StoppedRPS: 300}) {
			t.Fatalf("%+v %+v", res.Ramp, res.Segs)
		}
		if last := res.Segs[len(res.Segs)-1]; last.Verdict != "" || last.Unsent == 0 {
			t.Fatal("the test needs unsent requests after the verdict", last)
		}
		if !res.Valid {
			t.Error(res.InvalidReasons)
		}
	})
}

type lines struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

// The errors of the transport are told by their first text of each kind, with
// no token and no number of a user, and logged once a second.
func TestTransportErrors(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		var (
			mu   sync.Mutex
			user string
		)
		b := &bidder{do: func(q *asked, n int, _ time.Duration) behaviour {
			switch {
			case n%2 == 0:
				return behaviour{err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}
			case q.User.BuyerUID != "":
				mu.Lock()
				user = q.User.BuyerUID
				mu.Unlock()
				return behaviour{err: fmt.Errorf("malformed HTTP response %q", "?t="+fakeToken+" u="+q.User.BuyerUID)}
			}
			return behaviour{body: bidFor(q, "100")}
		}}
		var log lines
		cfg := config(f, b, &table{})
		cfg.Log = slog.New(slog.NewJSONHandler(&log, nil))
		res := do(t, cfg, steady())
		text, err := json.Marshal(res)
		if err != nil {
			t.Fatal(err)
		}
		var got struct {
			Errors []struct {
				Kind  string
				Count uint64
				First string
			} `json:"transport_errors"`
		}
		if err := json.Unmarshal(text, &got); err != nil {
			t.Fatal(err)
		}
		count := uint64(0)
		kinds := map[string]string{}
		for _, e := range got.Errors {
			count += e.Count
			kinds[e.Kind] = e.First
		}
		if len(kinds) != 2 || !strings.Contains(kinds["dial"], "connection refused") ||
			!strings.Contains(kinds["other"], "malformed HTTP response") ||
			count != res.Total.Errors+res.Warmup.Errors {
			t.Errorf("%+v, errors %d", got.Errors, res.Total.Errors)
		}
		logged := strings.Count(log.text.String(), "requests without an answer")
		if logged < 10 || logged > 13 { // 2 s of warm-up and 10 s of measurement
			t.Error("lines in the log:", logged)
		}
		for _, secret := range []string{fakeToken[:30], user, "exch-user-"} {
			if strings.Contains(string(text), secret) || strings.Contains(log.text.String(), secret) {
				t.Errorf("%q is told", secret)
			}
		}
		// Some requests were answered: the run counts.
		if !res.Valid {
			t.Error(res.InvalidReasons)
		}
	})
}

// A run in which no request got an answer does not count.
func TestNoAnswerAtAll(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{do: func(*asked, int, time.Duration) behaviour { return behaviour{err: errDown} }}
		res := do(t, config(f, b, &table{}), steady())
		if res.Valid || !strings.Contains(strings.Join(res.InvalidReasons, ";"), "got an answer") {
			t.Error(res.Valid, res.InvalidReasons)
		}
	})
}

// stuck is a table whose count never answers and, cancelled, gives an error that
// says nothing of why, as a driver may.
type stuck struct {
	*table
	counting chan struct{}
}

func (s stuck) Count(ctx context.Context, _ string) (uint64, error) {
	close(s.counting)
	<-ctx.Done()
	return 0, errors.New("driver: connection is gone")
}

func TestStopWhilePreparing(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		s := stuck{&table{}, make(chan struct{})}
		cfg := config(f, &bidder{}, s.table)
		cfg.Store = s
		m := NewManager(t.Context(), cfg)
		defer m.Close()
		if err := m.Start(steady()); err != nil {
			t.Fatal(err)
		}
		<-s.counting
		if err := m.Stop(); err != nil {
			t.Fatal(err)
		}
		if err := m.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		res, err := m.Result()
		if err != nil || res.State != StateDone || !res.Stopped || res.Error != "" {
			t.Errorf("%v %+v", err, res.Status)
		}
	})
}

func TestBusinessTimeWithoutAnEpoch(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		m := NewManager(t.Context(), config(f, &bidder{}, &table{}))
		defer m.Close()
		day := Request{Run: 1, Scenario: "day", Set: small}
		if err := m.Start(day); err == nil || !strings.Contains(err.Error(), "epoch_ms") {
			t.Error("a day at a scale of 60 without an epoch:", err)
		}
		_ = m.Stop()
		if err := m.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		// The truth of a click depends on the business hour: it is the same
		// whenever the run is made.
		play := func() (*Result, []float32) {
			s := &table{}
			res := do(t, config(f, &bidder{}, s), steady())
			var ctr []float32
			for _, r := range s.sorted("1") {
				ctr = append(ctr, r.TrueCTR)
			}
			return res, ctr
		}
		res, first := play()
		<-time.After(5 * time.Hour)
		_, second := play()
		if !slices.Equal(first, second) {
			t.Error("one seed gives another true CTR at another hour")
		}
		if res.EpochMs != time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC).UnixMilli() || res.TimeScale != 1 {
			t.Error(res.EpochMs, res.TimeScale)
		}
	})
}

// Each row is the answer of the bidder and the truth of the market, all of it.
func TestRowIsTheAnswer(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		// A price with a part of a micro-unit, and one below every floor.
		prices := []string{"35.0004", "80", "200", "25", "0.001"}
		var mu sync.Mutex
		sent := map[string]string{} // the price by the id of the request
		b := &bidder{do: func(q *asked, n int, _ time.Duration) behaviour {
			price := prices[n%len(prices)]
			mu.Lock()
			sent[q.ID] = price
			mu.Unlock()
			return behaviour{body: bidFor(q, price), delay: time.Duration(n%3) * time.Millisecond}
		}}
		s := &table{}
		start := time.Now()
		do(t, config(f, b, s), steady())

		run, err := f.Resolve("steady", small)
		if err != nil {
			t.Fatal(err)
		}
		m := marketOf(t, run)
		p, err := pool.Build(m, run.Exchanges, pool.Options{
			Size: 500, Advertisers: run.Keys.Seed.Advertisers, TmaxMs: run.Keys.TmaxDefaultMs, Run: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		asks := map[string]asked{}
		delays := map[string]uint32{}
		for n, q := range b.seen {
			asks[q.ID], delays[q.ID] = q, uint32(n%3)*1000
		}
		epoch := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
		outcomes := map[string]int{}
		for _, got := range s.sorted("1") {
			q := asks[got.RequestID]
			seq, err := strconv.ParseUint(got.RequestID[16:], 16, 64)
			if err != nil {
				t.Fatal(err)
			}
			entry := p.Entry(p.Index(seq))
			offset := got.SentAt.Sub(start)
			if offset < 2*time.Second || got.SentAt.UnixMilli() != q.Ext.SentMs {
				t.Fatal("sent_at", got.SentAt, q.Ext.SentMs)
			}
			var want truth.Row
			want.SentAt, want.RequestID, want.LatencyUs = got.SentAt, q.ID, delays[q.ID]
			want.Outcome, want.BidID = truth.Nobid, truth.NoBidID
			want.FloorMicros = entry.FloorMicros
			if want.CompetitorMicros, err = m.CompetitorBid(entry.Domain, seq); err != nil {
				t.Fatal(err)
			}
			muTrue, sigma := m.Competitor(entry.Domain)
			want.CompetitorMu, want.CompetitorSigma = float32(muTrue), float32(sigma)
			if q.Imp[0].Banner != nil {
				price := sent[q.ID]
				cid := uint32(1 + len(q.Site.Domain)%50)
				want.BidID = q.ID[:12] + "7" + q.ID[29:] + "8" + q.ID[17:]
				want.CampaignID = cid
				if want.BidPriceMicros, err = money.MicrosFromAuctionPrice(price); err != nil {
					t.Fatal(err)
				}
				hour := epoch.Add(offset).Hour()
				want.TrueCTR = float32(m.CTR(entry.Attrs, cid, hour, seq))
				want.TrueCVR = float32(m.CVR())
				switch {
				case want.BidPriceMicros < want.FloorMicros:
					want.Outcome = truth.Invalid
				case want.BidPriceMicros > want.CompetitorMicros && want.BidPriceMicros >= want.FloorMicros:
					want.Outcome, want.ClearPriceMicros = truth.Won, want.BidPriceMicros
					if q.At == 2 {
						want.ClearPriceMicros = max(want.CompetitorMicros, want.FloorMicros)
					}
				default:
					want.Outcome = truth.Lost
				}
			}
			if got != want {
				t.Fatalf("row\n got %+v\nwant %+v", got, want)
			}
			outcomes[want.Outcome]++
		}
		if len(outcomes) != 4 {
			t.Error("outcomes", outcomes)
		}
	})
}

// The bidder hangs and the generator is behind: nobody is named.
func TestRampWithAHungBidderAndALaggingGenerator(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		start := time.Now()
		b := &bidder{do: func(*asked, int, time.Duration) behaviour { return behaviour{hang: true} }}
		cfg := config(f, b, &table{})
		cfg.Inflight = 100
		cfg.Now = func() time.Time {
			now := time.Now()
			return now.Add(now.Sub(start) / (100 * time.Millisecond) * 20 * time.Millisecond)
		}
		req := ramp()
		req.Set = append(req.Set, "load.step_duration=2s")
		res := do(t, cfg, req)
		if res.Ramp == nil || *res.Ramp != (Ramp{StoppedBy: VerdictUnclear, StoppedRPS: 100}) {
			t.Fatalf("%+v %+v", res.Ramp, res.Segs)
		}
		if res.Valid {
			t.Error("valid")
		}
	})
}

// The steps that passed are not reported when the table of the run is wrong.
func TestPassedStepsOfABrokenRun(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{start: time.Now(), do: func(_ *asked, _ int, since time.Duration) behaviour {
			return behaviour{hang: since >= 12*time.Second}
		}}
		res := do(t, config(f, b, &table{fail: func(int) (bool, bool) { return true, false }}), ramp())
		if res.Ramp == nil || res.Ramp.LastOKRPS != 200 || res.Ramp.LastOKValid {
			t.Errorf("%+v %+v", res.Ramp, res.Truth)
		}
	})
}

// The verdict of a step by its counts alone.
func TestVerdictOfAStep(t *testing.T) {
	limits := &settings.StopWhen{TimeoutShare: 0.01, P99Ms: 45}
	// sent requests, of them answered, late, lagged, begun; every answer took us.
	step := func(sent, done, late, lagged, started uint64) tally {
		s := tally{Counts: Counts{Scheduled: sent, Sent: sent, Won: done, Late: late, Lagged: lagged}, started: started}
		s.lagDone = min(lagged, done)
		for i := range done {
			s.latency.add(1000)
			if i >= s.lagDone {
				s.onTime.add(1000)
			}
		}
		return s
	}
	unsent := func(s tally, n uint64) tally {
		s.Unsent, s.Scheduled = n, s.Sent+n
		return s
	}
	for name, tc := range map[string]struct {
		step tally
		want string
	}{
		"all answered":         {step(1000, 1000, 0, 0, 1000), VerdictOK},
		"late":                 {step(1000, 1000, 20, 0, 1000), VerdictBidder},
		"unanswered":           {step(1000, 900, 0, 0, 1000), VerdictBidder},
		"one of 100 lags":      {step(1000, 1000, 0, 10, 1000), VerdictOK},
		"lag, on time is fine": {step(1000, 1000, 0, 11, 1000), VerdictGenerator},
		// The sends that have not begun are behind their schedule, not
		// requests on time without an answer.
		"sends not begun":          {step(1000, 700, 0, 0, 700), VerdictGenerator},
		"not begun, on time waits": {step(1000, 600, 0, 0, 700), VerdictUnclear},
		// 10 sends of 1000 have not begun: they are not requests of the bidder
		// without an answer. 5 of the 990 begun ones are.
		"not begun are no answers": {step(1000, 985, 0, 0, 990), VerdictOK},
		"lag and unsent":           {unsent(step(1000, 1000, 0, 100, 1000), 1), VerdictUnclear},
		"unsent alone":             {unsent(step(1000, 1000, 0, 0, 1000), 500), VerdictUnclear},
		"unsent and late":          {unsent(step(1000, 500, 0, 0, 1000), 500), VerdictBidder},
	} {
		if got := verdictOf(&tc.step, &tc.step, limits); got != tc.want {
			t.Errorf("%s: %s, want %s", name, got, tc.want)
		}
	}
}

// A log output that hangs does not stop the sending.
func TestHungLogOutput(t *testing.T) {
	release, enough := make(chan struct{}), make(chan struct{})
	b := &bidder{do: func(_ *asked, n int, _ time.Duration) behaviour {
		if n == 150 {
			close(enough)
		}
		return behaviour{err: errDown}
	}}
	cfg := config(files(t), b, &table{})
	cfg.Log = slog.New(slog.NewJSONHandler(hung{release}, nil))
	m := NewManager(t.Context(), cfg)
	defer m.Close()
	defer close(release)
	req := steady()
	req.Set = append(req.Set, "warmup=1ms", "duration=2s")
	if err := m.Start(req); err != nil {
		t.Fatal(err)
	}
	select {
	case <-enough:
	case <-time.After(20 * time.Second):
		t.Error("the sending has stopped")
	}
}

// hung is a log output that takes nothing until it is released.
type hung struct{ release chan struct{} }

func (h hung) Write(p []byte) (int, error) {
	<-h.release
	return len(p), nil
}
