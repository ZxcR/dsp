package runner

import (
	"context"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/record"
)

// In the stand lab takes 200 ms of its cgroup a second and gets 100 requests,
// so 2000 µs a request. Its load starts 30 s after the stand is made and the
// measurement 5 s later: the windows begin at 35 s, 65 s, 95 s and so on.
const standLabUs = 2000.0

// more is extra processor time of lab, a tenth of the time from from to to:
// half as much again as lab takes anyway.
func more(from, to time.Duration) func(*machineState, time.Duration) {
	return func(m *machineState, since time.Duration) {
		m.cpu["lab1"] += min(max(since-from, 0), to-from) / 10
	}
}

// notChecked is what a run too short to be judged says.
const notChecked = "помехи внутри прогона не проверялись"

// long is a run of 3 minutes: six windows.
func long(duration string) Options {
	o := options()
	o.Duration = duration
	return o
}

func interference(rec *record.Record) string {
	var out []string
	for _, reason := range rec.Invalid {
		if strings.Contains(reason, "мешали") || strings.Contains(reason, "помехи") {
			out = append(out, reason)
		}
	}
	return strings.Join(out, "; ")
}

func TestWindowsOfAQuietRun(t *testing.T) {
	t.Parallel()
	// The rest of a duration that is no whole number of windows joins the last
	// one: its requests must be counted with its processor time.
	for duration, windows := range map[string]int{"3m": 6, "100s": 3, "45s": 1} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			rec := must(t, s.runner(t.TempDir()), long(duration))
			got := rec.Env.LabWindowsUs
			if len(got) != windows || len(rec.Invalid) != 0 {
				t.Fatal(duration, got, rec.Invalid)
			}
			for _, v := range got {
				if v < 0.9*standLabUs || v > 1.1*standLabUs {
					t.Error(duration, got)
					break
				}
			}
			report := record.Markdown(record.NewResult(rec))
			if !strings.Contains(report, "по окнам от 30s, мкс |") {
				t.Error(report)
			}
			if strings.Contains(report, notChecked) != (windows < 3) {
				t.Error(duration, rec.Notes)
			}
		})
	}
}

func TestDisturbedWindow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.machine = more(100*time.Second, 120*time.Second) // inside the third window
		rec := must(t, s.runner(t.TempDir()), long("3m"))
		refused(t, rec, "процессор lab на запрос в окне 3 из 6 выше медианы прогона")
	})
	// The warm-up is no window.
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.machine = more(30*time.Second, 35*time.Second)
		if rec := must(t, s.runner(t.TempDir()), long("3m")); len(rec.Invalid) != 0 {
			t.Error(rec.Invalid)
		}
	})
}

// Two windows are recorded and not judged, three are. The same disturbance, half
// of lab's time more in the second window.
func TestTwoAndThreeWindows(t *testing.T) {
	t.Parallel()
	const stat = "sys/fs/cgroup/docker/lab1/cpu.stat"
	disturbed := func(m *machineState, since time.Duration) {
		m.cpu["lab1"] += min(max(since-65*time.Second, 0), 30*time.Second) / 10
	}
	// The counter of lab goes back at the border at 65 s.
	unread := func(m *machineState, since time.Duration) {
		if since > 64*time.Second && since < 66*time.Second {
			m.cpu["lab1"] = 0
		}
	}
	gone := func(m *machineState, since time.Duration) {
		if since > 64*time.Second && since < 66*time.Second {
			m.missing = stat
		}
	}
	for name, c := range map[string]struct {
		duration string
		machine  func(*machineState, time.Duration)
		windows  int
		refused  string
	}{
		"two, disturbed":    {duration: "60s", machine: disturbed, windows: 2},
		"two, just short":   {duration: "89s", machine: disturbed, windows: 2},
		"three, disturbed":  {duration: "90s", machine: disturbed, windows: 3, refused: "в окне 2 из 3"},
		"two, gone back":    {duration: "60s", machine: unread},
		"three, gone back":  {duration: "90s", machine: unread, refused: "проверить нечем"},
		"two, never looked": {duration: "60s", machine: gone},
	} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			s.machine = c.machine
			rec := must(t, s.runner(t.TempDir()), long(c.duration))
			if len(rec.Env.LabWindowsUs) != c.windows {
				t.Error(name, rec.Env.LabWindowsUs)
			}
			noted := strings.Contains(strings.Join(rec.Notes, "\n"), notChecked)
			if noted != (c.refused == "") {
				t.Error(name, rec.Notes)
			}
			switch {
			case c.refused != "":
				refused(t, rec, c.refused)
			case interference(rec) != "":
				t.Error(name, rec.Invalid)
			// A source that was not read spoils the run by itself.
			case name != "two, never looked" && !record.Verify(rec, "").Passed():
				t.Error(name, rec.Invalid)
			}
		})
	}
}

// stalls makes the first status asked for after from answer at until, both of
// the time since the stand was made. The measurement begins at 35 s.
func stalls(from, until time.Duration) func(time.Duration) time.Duration {
	done := false
	return func(since time.Duration) time.Duration {
		if done || since < from {
			return 0
		}
		done = true
		return until - since
	}
}

// A look that comes late takes its border then, and the next one a window
// later. A run that is long enough and has too few windows all the same is not
// judged, so it does not count.
func TestLateLooks(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		duration    string
		from, until time.Duration
		windows     int
		refused     bool
	}{
		// Borders at 94.6 s, 124.6 s, 154.6 s and 184.6 s: not one of 0.4 s at 95 s.
		"over two borders": {duration: "3m", from: 60 * time.Second, until: 94600 * time.Millisecond, windows: 5},
		// Lateness up to a poll costs no window: the last border is at 95.2 s.
		"a little late": {duration: "90s", from: 94900 * time.Millisecond, until: 95200 * time.Millisecond, windows: 3},
		"two of three":  {duration: "90s", from: 75 * time.Second, until: 131 * time.Second, windows: 2, refused: true},
		// At 130 s only 25 s of the measurement are left: they are no window.
		"past the last border": {duration: "2m", from: 80 * time.Second, until: 130 * time.Second, windows: 2, refused: true},
	} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			s.stall = stalls(c.from, c.until)
			rec := must(t, s.runner(t.TempDir()), long(c.duration))
			if len(rec.Env.LabWindowsUs) != c.windows || strings.Contains(strings.Join(rec.Notes, "\n"), notChecked) {
				t.Error(name, rec.Env.LabWindowsUs, rec.Notes)
			}
			if !c.refused {
				if len(rec.Invalid) != 0 {
					t.Error(name, rec.Invalid)
				}
				return
			}
			refused(t, rec, "получилось окон 2, а нужно не меньше 3")
		})
	}
}

// A load that someone else stopped fails the run; its windows are not looked at.
func TestNoWindowsOfAForeignStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.answer = func(n int, _ *asked) reply {
			if n == 5000 { // 50 s after the start of the load
				if err := s.manager.Stop(); err != nil {
					t.Error(err)
				}
			}
			return reply{}
		}
		rec := must(t, s.runner(t.TempDir()), long("3m"))
		refused(t, rec, "нагрузку остановил не lab run")
		if rec.Env.LabWindowsUs != nil || interference(rec) != "" {
			t.Error(rec.Env.LabWindowsUs, rec.Invalid)
		}
	})
}

// A load that changes has no windows: its processor time for a request changes
// with it.
func TestNoWindowsOfAChangingLoad(t *testing.T) {
	t.Parallel()
	spike := Options{Scenario: "spike", RPS: 100, Duration: "3m", Set: []string{
		"warmup=5s", "seed.campaigns=100", "seed.advertisers=10",
	}}
	day := Options{Scenario: "day", RPS: 100, Duration: "3m", Set: []string{
		"warmup=5s", "seed.campaigns=100", "seed.advertisers=10", "active_campaigns=100",
	}}
	for name, o := range map[string]Options{"spike": spike, "day": day, "ramp": ramp()} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			s.machine = more(100*time.Second, 120*time.Second)
			if name == "ramp" {
				s.answer = sheds(350, 2)
			}
			rec := must(t, s.runner(t.TempDir()), o)
			if rec.Env.LabWindowsUs != nil || interference(rec) != "" {
				t.Error(name, rec.Env.LabWindowsUs, rec.Invalid)
			}
		})
	}
}

func TestWindowsWithoutTheCountersOfLab(t *testing.T) {
	t.Parallel()
	const stat = "sys/fs/cgroup/docker/lab1/cpu.stat"
	// The border of the second window is at 65 s.
	around := func(since time.Duration) bool { return since > 64*time.Second && since < 66*time.Second }
	for name, machine := range map[string]func(*machineState, time.Duration){
		"not read": func(m *machineState, since time.Duration) {
			if around(since) {
				m.missing = stat
			}
		},
		// The first reading of the measurement, at 35 s.
		"not read at the start": func(m *machineState, since time.Duration) {
			if since > 34*time.Second && since < 36*time.Second {
				m.missing = stat
			}
		},
		"gone back": func(m *machineState, since time.Duration) {
			if around(since) {
				m.cpu["lab1"] = 0
			}
		},
	} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			s.machine = machine
			rec := must(t, s.runner(t.TempDir()), long("3m"))
			refused(t, rec, "помехи по ходу нагрузки проверить нечем")
			if rec.Env.LabWindowsUs != nil {
				t.Error(name, rec.Env.LabWindowsUs)
			}
		})
	}
}

// A restart of a container fails the run by itself. That of lab leaves nothing
// to compare the windows of; that of the bidder does not touch them.
func TestWindowsAndARestart(t *testing.T) {
	t.Parallel()
	for service, windows := range map[string]int{"lab": 0, "bidder": 6} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			s.restarted, s.restartAt = service, 3 // the look after the load
			// A new container of lab counts from zero.
			if service == "lab" {
				s.machine = func(m *machineState, since time.Duration) {
					if since > 100*time.Second {
						m.cpu["lab1"] = (since - 100*time.Second) / 5
					}
				}
			}
			rec := must(t, s.runner(t.TempDir()), long("3m"))
			refused(t, rec, "перезапуск сервиса "+service)
			if len(rec.Env.LabWindowsUs) != windows || interference(rec) != "" {
				t.Error(service, rec.Env.LabWindowsUs, rec.Invalid)
			}
		})
	}
}

// A load that was stopped has a last window of no length to speak of.
func TestNoWindowsOfAStoppedRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		ctx, cancel := context.WithCancel(t.Context())
		s.answer = func(n int, _ *asked) reply {
			if n == 8000 { // 80 s after the start of the load
				cancel()
			}
			return reply{}
		}
		rec, err := s.runner(t.TempDir()).Run(ctx, long("3m"))
		if err != nil {
			t.Fatal(err)
		}
		if !rec.Interrupted || rec.Env.LabWindowsUs != nil || interference(rec) != "" {
			t.Error(rec.Env.LabWindowsUs, rec.Invalid)
		}
	})
}

func TestSpoiledWindow(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		windows []float64
		worst   int
		median  float64
		spoiled bool
	}{
		{[]float64{100, 100, 115}, 2, 100, false}, // exactly 15 %
		{[]float64{100, 100, 115.1}, 2, 100, true},
		{[]float64{116, 100, 100}, 0, 100, true},
		{[]float64{100, 100, 50}, 0, 100, false}, // a cheaper window spoils nothing
		{[]float64{90, 110, 100, 130}, 3, 105, true},
		{[]float64{100, 200}, 0, 0, false}, // two are not judged
		{[]float64{500}, 0, 0, false},
		{nil, 0, 0, false},
	} {
		worst, median, spoiled := spoiledWindow(c.windows)
		if worst != c.worst || median != c.median || spoiled != c.spoiled {
			t.Error(c.windows, worst, median, spoiled)
		}
	}
}

func TestSentBetween(t *testing.T) {
	t.Parallel()
	var seconds []exchange.Second
	for i, sent := range []uint64{10, 20, 40} {
		seconds = append(seconds, exchange.Second{Second: i, Summary: exchange.Summary{Counts: exchange.Counts{Sent: sent}}})
	}
	for _, c := range []struct {
		from, to time.Duration
		want     float64
	}{
		{0, 3 * time.Second, 70},
		{500 * time.Millisecond, 2500 * time.Millisecond, 45},
		{time.Second, 2 * time.Second, 20},
		{2 * time.Second, 9 * time.Second, 40},
		{5 * time.Second, 9 * time.Second, 0},
	} {
		if got := sentBetween(seconds, c.from, c.to); got != c.want {
			t.Error(c.from, c.to, got)
		}
	}
}

// The rule between runs is about lab alone: a variant that changes what the
// bidder spends is compared, a machine that was disturbed during one run is not.
func TestInterferenceBetweenTheRunsOfAB(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		bidder, lab time.Duration // of the run of the variant, or of the third run
		invalid     bool
	}{
		"a slower bidder":      {bidder: 200 * time.Microsecond},
		"a machine in the way": {lab: 4, invalid: true},
	} {
		synctest.Test(t, func(t *testing.T) {
			s, runs := newStand(t), t.TempDir()
			s.answer = func(int, *asked) reply { return reply{delay: time.Millisecond} }
			variant, err := ParseVariant([]string{"env.bidder.GOGC=400"})
			if err != nil {
				t.Fatal(err)
			}
			started := 0
			slower := time.Duration(0) // the share of since that lab takes more
			s.machine = func(m *machineState, since time.Duration) {
				if slower > 0 {
					m.cpu["lab1"] += since / slower
				}
			}
			s.onStart = func() {
				started++
				run := s.exchanges[len(s.exchanges)-1].Run
				gogc := s.gogc(run)
				s.mu.Lock()
				defer s.mu.Unlock()
				s.cpuPerReq, slower = 100*time.Microsecond, 0
				if gogc && c.bidder > 0 {
					s.cpuPerReq = c.bidder
				}
				// All of the third run: its windows are alike.
				if started == 3 && c.lab > 0 {
					slower = 5 * c.lab // 25 % more
				}
			}
			got, err := s.runner(runs).AB(t.Context(), long("90s"), 3, variant)
			if err != nil || got.Failed() {
				t.Fatal(name, err, got.Base, got.Compared)
			}
			cpu := got.Compared.Metrics[0]
			data, err := os.ReadFile(got.Report)
			if err != nil {
				t.Fatal(err)
			}
			if c.invalid {
				if got.OK() || cpu.Verdict != record.None || !strings.Contains(string(data), "Сравнение недействительно") {
					t.Error(name, got.OK(), cpu.Verdict, string(data))
				}
				return
			}
			if !got.OK() || cpu.Verdict != record.Worse || got.Compared.Invalid != "" ||
				len(got.Compared.Unchecked) > 0 {
				t.Error(name, got.OK(), cpu.Verdict, got.Compared.Invalid, got.Compared.Unchecked)
			}
		})
	}
}

// The trace of spike has a limit of its own, which judges nothing.
func TestTraceOfASpike(t *testing.T) {
	t.Parallel()
	spike := func(set ...string) Options {
		return Options{Scenario: "spike", RPS: 100, Duration: "30s", Set: append([]string{
			"warmup=5s", "seed.campaigns=100", "seed.advertisers=10", "load.spike_at=10s", "load.spike_duration=5s",
		}, set...)}
	}
	for _, c := range []struct {
		delay time.Duration
		set   []string
		trace bool
	}{
		{delay: 60 * time.Millisecond, trace: true}, // above 45 ms of scenarios.yaml
		{delay: 30 * time.Millisecond},
		{delay: 30 * time.Millisecond, set: []string{"limits.trace_p99_ms=20"}, trace: true},
	} {
		synctest.Test(t, func(t *testing.T) {
			s := newStand(t)
			s.answer = func(int, *asked) reply { return reply{delay: c.delay} }
			rec := must(t, s.runner(t.TempDir()), spike(c.set...))
			if (s.traces == 1) != c.trace || (rec.Trace != "") != c.trace {
				t.Error(c.delay, c.set, s.traces, rec.Trace, rec.Notes)
			}
			if !record.Verify(rec, "").Passed() || rec.Limits.P99MsMax != nil {
				t.Error(c.delay, c.set, rec.Invalid, record.Verify(rec, ""))
			}
		})
	}
}
