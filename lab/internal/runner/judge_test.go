package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/settings"
)

// The exchange that could not send on schedule, here because too many requests
// wait for an answer, gives no measurement.
func TestLaggingGenerator(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t, func(c *exchange.Config) { c.Inflight = 5 })
		s.answer = func(int, *asked) reply { return reply{delay: 90 * time.Millisecond} }
		rec := must(t, s.runner(t.TempDir()), options())
		refused(t, rec, "отставание генератора")
	})
}

// Without cores of their own the answers are still checked; the latency is only
// printed and the run takes part in no comparison.
func TestUnpinnedAllowed(t *testing.T) {
	t.Parallel()
	unpinned := func(m *machineState, _ time.Duration) { m.bidderCPUs, m.labCPUs = "0-7", "0-7" }
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.machine = unpinned
		s.answer = func(int, *asked) reply { return reply{delay: 60 * time.Millisecond} }
		o := options()
		o.AllowUnpinned = true
		rec := must(t, s.runner(t.TempDir()), o)
		res := record.NewResult(rec)
		if !res.Passed || !rec.Unmeasured || len(rec.Invalid) != 0 {
			t.Fatal(rec.Invalid, res.Checks)
		}
		text := record.Markdown(res)
		if !strings.Contains(text, "замер не засчитан") || !strings.Contains(text, "только печатается") {
			t.Error(text)
		}
		other := *rec
		other.RunID = "x"
		if c, err := record.Compare([]*record.Record{rec}, []*record.Record{&other}); err != nil || len(c.Used) != 0 {
			t.Error(c, err)
		}
	})
	// A wrong answer still fails such a run.
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.machine = unpinned
		s.answer = func(n int, _ *asked) reply {
			if n == 700 {
				return reply{body: `{"id":"other"}`}
			}
			return reply{}
		}
		o := options()
		o.AllowUnpinned = true
		rec := must(t, s.runner(t.TempDir()), o)
		if record.Verify(rec, "").Passed() || record.Verify(rec, "valid").Passed() {
			t.Error("an invalid answer passes")
		}
	})
}

func TestTraceOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.answer = func(int, *asked) reply { return reply{delay: 60 * time.Millisecond} }
		rec := must(t, s.runner(runs), options())
		if s.traces != 1 || rec.Trace != "trace.out" {
			t.Fatal(s.traces, rec.Trace)
		}
		if data, err := os.ReadFile(filepath.Join(runs, rec.RunID, rec.Trace)); err != nil || string(data) != "trace" {
			t.Error(string(data), err)
		}
		// p99 above the limit of the scenario and nothing else.
		if len(rec.Invalid) != 0 || record.Verify(rec, "latency").Passed() {
			t.Error(rec.Invalid)
		}
	})
}

// ramp is steps of 10 s at 100, 200, 300... requests a second.
func ramp(set ...string) Options {
	return Options{Scenario: "ramp", Set: append([]string{
		"warmup=5s", "seed.campaigns=100", "seed.advertisers=10",
		"load.start_rps=100", "load.step_rps=100", "load.step_duration=10s",
	}, set...)}
}

// sheds is a bidder that sheds the share of requests above its capacity, and
// answers them fast: the limits of the scenario do not see it.
func sheds(capacity, every int) func(int, *asked) reply {
	var last []time.Time
	return func(n int, _ *asked) reply {
		now := time.Now()
		last = append(last, now)
		for now.Sub(last[0]) > time.Second {
			last = last[1:]
		}
		return reply{shed: len(last) > capacity && n%every == 0}
	}
}

func TestRampStopsWhereTheBidderSheds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.answer = sheds(350, 10)
		rec := must(t, s.runner(t.TempDir()), ramp())
		if rec.Ramp == nil || rec.Ramp.LastOKRPS != 300 || !rec.Ramp.LastOKValid ||
			rec.Ramp.StoppedBy != exchange.VerdictBidder || rec.Ramp.StoppedRPS != 400 {
			t.Fatalf("%+v %v", rec.Ramp, rec.Invalid)
		}
		if !record.Verify(rec, "").Passed() {
			t.Error(rec.Invalid, record.Verify(rec, ""))
		}
		// The load was stopped after the step, far from any limit of the exchange.
		if !rec.Exchange.Stopped || len(rec.Exchange.Segs) > 6 {
			t.Error(rec.Exchange.Stopped, len(rec.Exchange.Segs))
		}
	})
}

// A busy lab makes the last step unclear and leaves the steps before it.
func TestRampWithBusyLab(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.answer = sheds(350, 10)
		s.machine = func(m *machineState, since time.Duration) {
			// From the fourth step on lab has no core to spare.
			if from := 66 * time.Second; since > from {
				for _, c := range []int{2, 3} {
					m.cores[c] = from/10 + (since-from)*9/10
				}
				m.cpu["lab1"] = 2 * (from/10 + (since-from)*9/10)
			}
		}
		rec := must(t, s.runner(t.TempDir()), ramp())
		if rec.Ramp.LastOKRPS != 300 || !rec.Ramp.LastOKValid || rec.Ramp.StoppedBy != exchange.VerdictUnclear {
			t.Fatalf("%+v %v", rec.Ramp, rec.Invalid)
		}
		refused(t, rec, "ядра lab заняты")
	})
}

func TestRampWithoutShedSeries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.noShedSeries = true
		var count int
		s.answer = func(int, *asked) reply {
			if count++; count > 1500 {
				return reply{delay: 90 * time.Millisecond}
			}
			return reply{}
		}
		rec := must(t, s.runner(t.TempDir()), ramp())
		if rec.Ramp.LastOKRPS != 0 {
			t.Errorf("%+v", rec.Ramp)
		}
		refused(t, rec, "доля shed ступени не измерена")
	})
}

func TestStepEnd(t *testing.T) {
	t.Parallel()
	share := func(v float64) *float64 { return &v }
	for _, tc := range []struct {
		step record.Step
		want string
	}{
		{record.Step{Verdict: "ok", ShedShare: share(0.01), LabBusy: share(0.75)}, ""},
		{record.Step{Verdict: "ok", ShedShare: share(0.0101)}, "bidder"},
		{record.Step{Verdict: "bidder", ShedShare: share(0)}, "bidder"},
		{record.Step{Verdict: "bidder", ShedShare: share(0), LabBusy: share(0.8)}, "unclear"},
		{record.Step{Verdict: "ok", ShedShare: share(0.5), LabBusy: share(0.8)}, "unclear"},
		{record.Step{Verdict: "ok", ShedShare: share(0), LabBusy: share(0.8)}, "generator"},
		{record.Step{Verdict: "generator", ShedShare: share(0)}, "generator"},
		{record.Step{Verdict: "unclear", ShedShare: share(0)}, "unclear"},
		{record.Step{Verdict: "ok"}, "unclear"},
		{record.Step{}, unjudged},
		{record.Step{ShedShare: share(0.5)}, "bidder"},
	} {
		if got := stepEnd(tc.step); got != tc.want {
			t.Errorf("%+v: %q, want %q", tc.step, got, tc.want)
		}
	}
}

// Spike: the answers come late for 15 seconds after the spike, so the way back
// to normal is too long.
func TestSpikeRun(t *testing.T) {
	t.Parallel()
	spike := Options{Scenario: "spike", RPS: 100, Duration: "40s", Set: []string{
		"warmup=5s", "seed.campaigns=100", "seed.advertisers=10", "load.spike_at=10s", "load.spike_duration=5s",
	}}
	for slow, passes := range map[time.Duration]bool{0: true, 15 * time.Second: false} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			var first time.Time
			s.answer = func(n int, _ *asked) reply {
				if n == 0 {
					first = time.Now()
				}
				// The spike ends 20 s after the first request.
				if since := time.Since(first); since > 20*time.Second && since < 20*time.Second+slow {
					return reply{delay: 200 * time.Millisecond}
				}
				return reply{}
			}
			rec := must(t, s.runner(t.TempDir()), spike)
			checks := record.Verify(rec, "")
			if checks.Passed() != passes {
				t.Error(slow, rec.Invalid, checks)
			}
			got, ok := record.Spike(rec.Exchange)
			if !ok || got.RecoverS == nil || (*got.RecoverS <= 1) != passes {
				t.Errorf("%v %+v", slow, got)
			}
		})
	}
}

func leaky(t *testing.T) (logs map[string]string, secrets []string) {
	t.Helper()
	files, err := settings.Load(configs, "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	run, err := files.Resolve("steady", []string{"seed.campaigns=100"})
	if err != nil {
		t.Fatal(err)
	}
	m, err := market.New(run.Traffic, 100)
	if err != nil {
		t.Fatal(err)
	}
	user := m.UserID(uint32(run.Traffic.Users - 1))
	token := "EAGT8vDB0nw6i05fanuMnQ528BYHoUZdtw4PiefIholy6mtDvXm27OVqOGKPrb61ObukWcqUAiCgksB6p1wHsbkgelfj52fy2xdHmg6xFtxgV5D83A"
	cut := "FQGT8vDB03__gAAAAAAAAP8VjQG2"
	ips, agents := personal(t, 1)
	logs = map[string]string{
		"bidder": `{"msg":"bad request","user":"` + strings.ToUpper(user) + `"}` + "\n" +
			`{"msg":"bad request","ip":"` + ips[0] + `","ua":"` + agents[0] + `"}` + "\n" +
			`{"msg":"panic","token":"` + token + `"}` + "\n",
		"lab": "buyer exch-user-4211 from https://t.example/v1/click?t=" + cut + "\n" +
			// Neither a user nor a token: an id of a request and a revision.
			`{"id":"00000000000000010000000000000002","version":"6d1b74a0000000000000000000000000000000000"}` + "\n",
	}
	return logs, []string{user, strings.ToUpper(user), token, cut, "exch-user-4211", ips[0], agents[0]}
}

func TestLeaksAreFoundAndNotPrinted(t *testing.T) {
	t.Parallel()
	logs, secrets := leaky(t)
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.logs = logs
		rec := must(t, s.runner(runs), options())
		want := []record.Leak{
			{Service: "bidder", Kind: "IP пользователя", Count: 1},
			{Service: "bidder", Kind: "номер пользователя", Count: 1},
			{Service: "bidder", Kind: "полный User-Agent", Count: 1},
			{Service: "bidder", Kind: "токен", Count: 1},
			{Service: "lab", Kind: "номер пользователя на бирже", Count: 1},
			{Service: "lab", Kind: "токен в ссылке", Count: 1},
		}
		if !slices.Equal(rec.Leaks, want) {
			t.Fatalf("%+v", rec.Leaks)
		}
		if record.Verify(rec, "").Passed() || record.Verify(rec, record.CheckLogs).Passed() {
			t.Error("a leak passes")
		}
		for _, name := range []string{record.File, record.ResultFile, record.ReportFile} {
			data, err := os.ReadFile(filepath.Join(runs, rec.RunID, name))
			if err != nil {
				t.Fatal(err)
			}
			for _, secret := range secrets {
				if strings.Contains(string(data), secret) {
					t.Errorf("%s holds %q", name, secret)
				}
			}
		}
	})
}

// The base and the variant alternate, a pair has one seed, and nothing of the
// variant is left.
func TestAB(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.answer = func(int, *asked) reply { return reply{delay: time.Millisecond} }
		variant, err := ParseVariant([]string{"env.bidder.GOGC=400", "image.lab=new"})
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.runner(runs).AB(t.Context(), options(), 3, variant)
		if err != nil || got.Failed() {
			t.Fatal(err, got.Base[0].Invalid)
		}
		var order []string
		for _, req := range s.exchanges {
			kind := "base"
			if s.gogc(req.Run) {
				kind = "variant"
			}
			order = append(order, kind+" "+strconv.FormatUint(req.Seed, 10))
		}
		want := []string{"base 1", "variant 1", "variant 2", "base 2", "base 3", "variant 3"}
		if !slices.Equal(order, want) {
			t.Error(order)
		}
		for i := range got.Base {
			if got.Base[i].Seed != got.Variant[i].Seed || len(got.Base[i].Variant) != 0 || len(got.Variant[i].Variant) != 2 {
				t.Error(i, got.Base[i].Variant, got.Variant[i].Variant)
			}
		}
		if !got.OK() || len(got.Compared.Used) != 3 || got.Compared.Metrics[0].Verdict != record.Same {
			t.Errorf("%+v", got.Compared)
		}
		if data, err := os.ReadFile(got.Report); err != nil || !strings.Contains(string(data), "не видно разницы") {
			t.Error(err)
		}
		// Each run of the variant is followed by the restart that removes it.
		last := s.restarts[len(s.restarts)-1]
		if last[0].Env != nil || last[1].Env != nil || last[1].Image != "dsp-lab:v1" {
			t.Errorf("%+v", last)
		}
		if _, err := os.Stat(filepath.Join(runs, replacedFile)); !os.IsNotExist(err) {
			t.Error("replacements stay", err)
		}
		if n := len(s.restarts); n != 9 {
			t.Error("restarts", n)
		}
	})
}

// gogc tells whether the bidder of the run was restarted with the variant.
func (s *stand) gogc(run uint64) bool {
	for _, services := range s.restarts {
		for _, x := range services {
			if x.Env["DSP_LAB_RUN_ID"] == strconv.FormatUint(run, 10) {
				return x.Env["GOGC"] == "400"
			}
		}
	}
	return false
}

func TestABStops(t *testing.T) {
	t.Parallel()
	variant := Variant{Env: map[string]map[string]string{"bidder": {"GOGC": "400"}}, Names: []string{"env.bidder.GOGC=400"}}
	left := func(t *testing.T, s *stand, runs string) {
		t.Helper()
		last := s.restarts[len(s.restarts)-1]
		if len(last) != 1 || last[0].Env != nil || last[0].Image != "dsp-bidder:v1" {
			t.Errorf("the variant stays: %+v", last)
		}
		if _, err := os.Stat(filepath.Join(runs, replacedFile)); !os.IsNotExist(err) {
			t.Error("replacements stay", err)
		}
	}
	t.Run("interrupt", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s, runs := newStand(t), t.TempDir()
			ctx, cancel := context.WithCancel(t.Context())
			starts := 0
			s.onStart = func() { starts++ }
			s.answer = func(int, *asked) reply {
				if starts == 2 { // the variant of the first pair
					cancel()
				}
				return reply{}
			}
			got, err := s.runner(runs).AB(ctx, options(), 3, variant)
			if !errors.Is(err, context.Canceled) || len(s.exchanges) != 2 || !got.Failed() {
				t.Error(err, len(s.exchanges))
			}
			left(t, s, runs)
		})
	})
	t.Run("error", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			s, runs := newStand(t), t.TempDir()
			s.failRestart = func(services []orch.Service) error {
				if services[0].Env["GOGC"] != "" {
					return errors.New("docker compose up: exit status 1")
				}
				return nil
			}
			_, err := s.runner(runs).AB(t.Context(), options(), 3, variant)
			if err == nil || len(s.exchanges) != 1 {
				t.Error(err, len(s.exchanges))
			}
			left(t, s, runs)
		})
	})
}

// What spoils the whole run spoils the steps that passed too.
func TestRampOfASpoiledRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.answer = sheds(350, 10)
		s.control = []float64{1000, 900}
		rec := must(t, s.runner(t.TempDir()), ramp())
		if rec.Ramp.LastOKRPS != 300 || rec.Ramp.LastOKValid {
			t.Errorf("%+v", rec.Ramp)
		}
		refused(t, rec, "контрольный расчёт")
	})
}

// What stage 1 does not do is named, not counted as done.
func TestSkippedIsNamed(t *testing.T) {
	t.Parallel()
	files, err := settings.Load(configs, "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	for scenario, want := range map[string]string{"burst": "demand_factor 6", "updates": "control", "steady": ""} {
		run, err := files.Resolve(scenario, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(skipped(run.Scenario), "; "); (want == "") != (got == "") || !strings.Contains(got, want) {
			t.Errorf("%s: %q", scenario, got)
		}
	}
}
