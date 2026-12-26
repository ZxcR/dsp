package runner

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
)

func must(t *testing.T, r *Runner, o Options) *record.Record {
	t.Helper()
	rec, err := r.Run(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestGoodRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		rec := must(t, s.runner(runs), options())
		checks := record.Verify(rec, "")
		if !checks.Passed() || len(rec.Invalid) > 0 {
			t.Fatalf("%+v %v", checks, rec.Invalid)
		}
		// The order of TZ 7.3.
		want := []string{
			"containers", "import", "restart bidder,control,lab", "containers", "containers",
			"logs bidder", "logs control", "logs lab",
		}
		if !slices.Equal(s.calls, want) {
			t.Error("calls", s.calls)
		}
		// bidder, control and lab are restarted with the variables of the lab, on
		// the images they ran.
		b := s.restarts[0][0]
		day := time.Date(2030, 1, 8, 12, 0, 0, 0, time.UTC).UnixMilli()
		if b.Image != "dsp-bidder:v1" || len(b.Env) != 4 || b.Env["DSP_LAB_RUN_ID"] != "1" ||
			b.Env["DSP_LAB_TIME_SCALE"] != "1" || b.Env["DSP_LAB_EPOCH_MS"] != strconv.FormatInt(day, 10) {
			t.Errorf("%+v", b)
		}
		req := s.exchanges[0]
		if req.EpochMs != day || strconv.FormatInt(req.StartMs, 10) != b.Env["DSP_LAB_STARTED_MS"] || req.Run != 1 {
			t.Errorf("%+v %v", req, b.Env)
		}
		// The control and lab get the same business clock.
		for _, other := range s.restarts[0][1:] {
			if !maps.Equal(other.Env, b.Env) || other.Mark != "" {
				t.Errorf("%+v", other)
			}
		}
		if campaigns, imports := s.ctl.Count(); campaigns != 100 || imports != 1 || !slices.Equal(s.imports, []int{100}) {
			t.Error(campaigns, imports, s.imports)
		}
		// 100 µs of the bidder for a request.
		if v := rec.Bidder.CPUUsPerRequest; v == nil || *v < 99 || *v > 101 {
			t.Error("cpu per request", v)
		}
		if rec.Truth == nil || rec.Truth.Won == 0 || rec.Truth.SpendMicros <= 0 || rec.Truth.Rows != rec.Exchange.Total.Sent {
			t.Errorf("%+v", rec.Truth)
		}
		if rec.CPUModel != "Fake CPU" || rec.Images["kafka"].Ref != "dsp-kafka:v1" || len(rec.SettingsHash) != 16 {
			t.Errorf("%q %+v %q", rec.CPUModel, rec.Images, rec.SettingsHash)
		}
		if e := rec.Env; e.ControlBefore != 1000 || e.ControlAfter != 1000 || e.ControlBeforeMedian != 500 ||
			e.ControlAfterMedian != 500 {
			t.Error("control", e.ControlBefore, e.ControlBeforeMedian, e.ControlAfter, e.ControlAfterMedian)
		}
		if f := rec.Env.ForeignShare; f == nil || *f > 0.01 {
			t.Error("foreign", f)
		}
		if v := rec.Env.LabBusyShare; v == nil || *v < 0.08 || *v > 0.12 {
			t.Error("lab busy", v)
		}
		if rec.Env.Services["kafka"].MemoryBytes != 100<<20 || len(rec.Env.Services) != 5 {
			t.Error(rec.Env.Services)
		}
		if s.traces != 0 {
			t.Error("trace of a fast bidder")
		}
		for _, name := range []string{record.File, record.ResultFile, record.ReportFile} {
			if _, err := os.Stat(filepath.Join(runs, rec.RunID, name)); err != nil {
				t.Error(err)
			}
		}
		result, err := os.ReadFile(filepath.Join(runs, rec.RunID, record.ResultFile))
		if err != nil || !strings.Contains(string(result), `"control_after_median": 500`) {
			t.Error(err, string(result))
		}
		read, err := record.Read(runs, rec.RunID)
		if err != nil || !record.Verify(read, "").Passed() {
			t.Error(err)
		}
		report, err := os.ReadFile(filepath.Join(runs, rec.RunID, record.ReportFile))
		if err != nil || !strings.Contains(string(report), "**Итог: ПРОЙДЕН.**") ||
			!strings.Contains(string(report), "пропущена: проверка этапа 4") ||
			!strings.Contains(string(report), record.Rubles(rec.Truth.SpendMicros)) ||
			!strings.Contains(string(report), "faults.dup_share") ||
			!strings.Contains(string(report), "| Тот же расчёт по медиане, справочно | 500 / 500 |") {
			t.Error(err, string(report))
		}
	})
}

// Each reason alone, from one faked source: the run is invalid and fails, and
// compare does not take it.
func TestEveryReasonInvalidates(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		fault func(s *stand)
		want  string
	}{
		"swap of the bidder": {func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) {
				if since > 45*time.Second {
					m.ctrSwap["bidder1"] = 3000
				}
			}
		}, "swap у контейнеров bidder и lab: 3000 страниц на "},
		"swap of lab": {func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) {
				if since > 45*time.Second {
					m.ctrSwap["lab1"] = 2000
				}
			}
		}, "swap у контейнеров bidder и lab: 2000 страниц на "},
		"swap of lab not read": {func(s *stand) {
			s.machine = func(m *machineState, _ time.Duration) { m.missing = "sys/fs/cgroup/docker/lab1/memory.stat" }
		}, "memory.stat"},
		"memory limit of the bidder": {func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) { m.atLimit["bidder1"] = uint64(since / (40 * time.Second)) }
		}, "контейнер bidder упёрся"},
		"memory limit of lab": {func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) { m.atLimit["lab1"] = uint64(since / (40 * time.Second)) }
		}, "контейнер lab упёрся"},
		"foreign load": {func(s *stand) {
			// A fifth of one of the four cores is taken by nobody of ours.
			s.machine = func(m *machineState, since time.Duration) { m.cores[0] += since / 4 }
		}, "чужая нагрузка"},
		"busy lab": {func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) {
				m.cores[2], m.cores[3], m.cpu["lab1"] = since*8/10, since*8/10, since*16/10
			}
		}, "ядра lab заняты на 80 %"},
		"control calculation":        {func(s *stand) { s.control = []float64{1000, 940} }, "разошёлся на 6.0 %"},
		"control calculation faster": {func(s *stand) { s.control = []float64{1000, 1060} }, "разошёлся на 6.0 %"},
		"control not done":           {func(s *stand) { s.control = []float64{-1} }, "контрольный расчёт не выполнен"},
		"lost rows":                  {func(s *stand) { s.table.lose = true }, "потеряны строки truth.auctions"},
		"table not read":             {func(s *stand) { s.table.down = "totals" }, "truth.auctions не прочитана"},
		"restart":                    {func(s *stand) { s.restartAt = 3 }, "перезапуск сервиса bidder"},
		"bidder counted less":        {func(s *stand) { s.countShare = 0.9 }, "бидер насчитал"},
		"no metrics":                 {func(s *stand) { s.noMetrics = true }, "метрики бидера не прочитаны"},
		"no /proc/vmstat": {func(s *stand) {
			s.machine = func(m *machineState, _ time.Duration) { m.missing = "proc/vmstat" }
		}, "swap: "},
		"no /proc/stat": {func(s *stand) {
			s.machine = func(m *machineState, _ time.Duration) { m.missing = "proc/stat" }
		}, "busy time of the cores"},
		"no cgroup": {func(s *stand) {
			s.machine = func(m *machineState, _ time.Duration) { m.missing = "sys/fs/cgroup/docker/bidder1/memory.events" }
		}, "cgroup of container bidder1"},
		"no cpuinfo": {func(s *stand) {
			s.machine = func(m *machineState, _ time.Duration) { m.missing = "proc/cpuinfo" }
		}, "proc/cpuinfo"},
		"no logs": {func(s *stand) { s.logs = map[string]string{"lab": "unreadable"} }, "логи lab не прочитаны"},
		"cores not pinned": {func(s *stand) {
			s.machine = func(m *machineState, _ time.Duration) { m.bidderCPUs, m.labCPUs = "0-7", "0-7" }
		}, "нет своих ядер"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, runs := newStand(t), t.TempDir()
				tc.fault(s)
				rec, err := s.runner(runs).Run(t.Context(), options())
				if err != nil {
					t.Fatal(err)
				}
				refused(t, rec, tc.want)
			})
		})
	}
}

// refused: the run is invalid for the reason, fails and takes part in no
// comparison.
func refused(t *testing.T, rec *record.Record, want string) {
	t.Helper()
	if !strings.Contains(strings.Join(rec.Invalid, "\n"), want) {
		t.Fatalf("reasons %q, want %q", rec.Invalid, want)
	}
	if record.Verify(rec, "").Passed() {
		t.Error("an invalid run passes")
	}
	if res := record.NewResult(rec); res.Passed || !strings.Contains(record.Markdown(res), "НЕДЕЙСТВИТЕЛЕН") {
		t.Error("the report hides it")
	}
	other := *rec
	other.RunID += "0"
	compared, err := record.Compare([]*record.Record{rec}, []*record.Record{&other})
	if err != nil || len(compared.Used) != 0 || len(compared.Dropped) != 1 {
		t.Errorf("compare takes it: %v %+v", err, compared)
	}
}

func TestInterrupt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		ctx, cancel := context.WithCancel(t.Context())
		s.answer = func(n int, _ *asked) reply {
			if n == 1000 {
				cancel()
			}
			return reply{}
		}
		rec, err := s.runner(runs).Run(ctx, options("bidder.top_k=10"))
		if err != nil {
			t.Fatal(err)
		}
		refused(t, rec, "прогон прерван")
		if !rec.Interrupted || rec.Exchange == nil || !rec.Exchange.Stopped {
			t.Errorf("%+v", rec.Exchange)
		}
		// The replaced setting is gone, on the image the bidder ran.
		if len(s.restarts) != 2 || s.restarts[1][0].Env != nil || s.restarts[1][0].Image != "dsp-bidder:v1" {
			t.Errorf("%+v", s.restarts)
		}
		if status := s.manager.Status(); status.State != "done" {
			t.Error(status.State)
		}
	})
}

func TestFailureKeepsNoReplacement(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		broken := true
		s.failRestart = func([]orch.Service) error {
			if broken {
				return errors.New("docker compose up: exit status 1")
			}
			return nil
		}
		o := options()
		o.Variant = Variant{Env: map[string]map[string]string{"lab": {"GOGC": "400"}}, Images: map[string]string{"bidder": "dsp-bidder:pgo"}}
		rec, err := s.runner(runs).Run(t.Context(), o)
		if err == nil {
			t.Fatal("no error")
		}
		refused(t, rec, "прогон не состоялся")
		if _, err := os.Stat(filepath.Join(runs, replacedFile)); err != nil {
			t.Fatal("the replacements are forgotten", err)
		}
		// The next run brings the services back before anything else.
		broken = false
		s.restarts, s.calls = nil, nil
		if _, err := s.runner(runs).Run(t.Context(), options()); err != nil {
			t.Fatal(err)
		}
		want := []orch.Service{{Name: "bidder", Image: "dsp-bidder:v1"}, {Name: "lab", Image: "dsp-lab:v1"}}
		if s.calls[1] != "restart bidder,lab" || !slices.EqualFunc(s.restarts[0], want, func(a, b orch.Service) bool {
			return a.Name == b.Name && a.Image == b.Image && a.Env == nil
		}) {
			t.Error(s.calls, s.restarts[0])
		}
		if _, err := os.Stat(filepath.Join(runs, replacedFile)); !os.IsNotExist(err) {
			t.Error(err)
		}
	})
}

func TestVariantReachesTheServices(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		o := options("limits.p99_ms_max=20", "bidder.debug_delay_ms=0")
		var err error
		o.Variant, err = ParseVariant([]string{
			"bidder.top_k=10", "env.bidder.GOGC=400", "env.lab.GOMAXPROCS=2", "image.bidder=pgo", "budget.bid_exp_s=30",
			"snapshot.max_age_s=200",
		})
		if err != nil {
			t.Fatal(err)
		}
		rec := must(t, s.runner(runs), o)
		if !record.Verify(rec, "").Passed() || *rec.Limits.P99MsMax != 20 || len(rec.Variant) != 6 {
			t.Error(rec.Invalid, rec.Variant)
		}
		first := s.restarts[0]
		if len(first) != 3 || first[0].Name != "bidder" || first[1].Name != "control" || first[2].Name != "lab" ||
			first[0].Image != "dsp-bidder:pgo" || first[1].Image != "dsp-control:v1" || first[2].Image != "dsp-lab:v1" {
			t.Fatalf("%+v", first)
		}
		env := first[0].Env
		for key, want := range map[string]string{
			"DSP_BIDDER_TOP_K": "10", "GOGC": "400", "DSP_BUDGET_BID_EXP_S": "30", "DSP_BIDDER_DEBUG_DELAY_MS": "0",
			"DSP_LAB_RUN_ID": "1",
		} {
			if env[key] != want {
				t.Errorf("%s = %q", key, env[key])
			}
		}
		// A key of a shared section goes to both of its readers, the others to
		// their one.
		control := first[1].Env
		if control["DSP_SNAPSHOT_MAX_AGE_S"] != "200" || env["DSP_SNAPSHOT_MAX_AGE_S"] != "200" ||
			control["DSP_BIDDER_TOP_K"] != "" || control["DSP_BUDGET_BID_EXP_S"] != "" || first[1].Mark == "" {
			t.Error(control, env)
		}
		if first[2].Env["GOMAXPROCS"] != "2" || first[2].Env["DSP_LAB_RUN_ID"] != "1" {
			t.Error(first[2].Env)
		}
		// Back to normal, and nothing else was ever named.
		back := s.restarts[1]
		if len(back) != 3 || back[0].Image != "dsp-bidder:v1" || back[1].Name != "control" || back[0].Env != nil ||
			back[1].Env != nil || back[2].Env != nil {
			t.Errorf("%+v", back)
		}
	})
}

func TestWrongRequestTouchesNothing(t *testing.T) {
	t.Parallel()
	for _, o := range []Options{
		{Scenario: "nothing"}, {}, options("bidder.no_such_key=1"), options("nowhere.x=1"), options("load.nope=1"),
		{Scenario: "ramp", RPS: 100},
		{Scenario: "day", Duration: "4h"},
	} {
		s, runs := newStand(t), t.TempDir()
		// A request that is let through would run for hours: it is cut short.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if rec, err := s.runner(runs).Run(ctx, o); err == nil || rec != nil {
			t.Errorf("%+v: %v", o, err)
		}
		if len(s.calls) != 0 {
			t.Errorf("%+v: %v", o, s.calls)
		}
	}
}

func TestVariantParsing(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{
		"x", "a=", "env.bidder=1", "env.redis.X=1", "env.bidder.lower=1", "env.bidder.DSP_TOKEN_KEYS=1:abc",
		"env.lab.DSP_LAB_CLICKHOUSE_PASSWORD=hunter2", "env.bidder.DSP_LAB_RUN_ID=3", "image.kafka=1",
	} {
		_, err := ParseVariant([]string{bad})
		if err == nil || strings.Contains(err.Error(), "hunter2") || strings.Contains(err.Error(), "1:abc") {
			t.Error(bad, err)
		}
	}
	v, err := ParseVariant([]string{"image.bidder=reg.example/dsp:1"})
	if err != nil || v.Images["bidder"] != "reg.example/dsp:1" {
		t.Error(v, err)
	}
}

// The number grows past the folders that were deleted, and one folder of runs
// takes one command at a time.
func TestNumberAndLock(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		r := s.runner(runs)
		first, second := must(t, r, options()), must(t, r, options())
		if first.Run != 1 || second.Run != 2 {
			t.Fatal(first.Run, second.Run)
		}
		if err := os.RemoveAll(runs); err != nil {
			t.Fatal(err)
		}
		unlock, err := r.Lock()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.runner(runs).Lock(); err == nil || !strings.Contains(err.Error(), "another lab run") {
			t.Error("a second run is let in", err)
		}
		unlock()
		again, err := r.Lock()
		if err != nil {
			t.Fatal(err)
		}
		defer again()
		third := must(t, r, options())
		if third.Run != 3 {
			t.Error("the business day repeats", third.Run)
		}
		if day := time.UnixMilli(third.EpochMs).UTC(); day != time.Date(2030, 1, 22, 12, 0, 0, 0, time.UTC) {
			t.Error(day)
		}
		// A folder above the table wins too.
		if err := os.Mkdir(filepath.Join(runs, "40"), 0o755); err != nil {
			t.Fatal(err)
		}
		if rec := must(t, r, options()); rec.Run != 41 {
			t.Error(rec.Run)
		}
		s.table.down = "last-run"
		if _, err := r.Run(t.Context(), options()); err == nil {
			t.Error("a number without the table")
		}
	})
}

// A day starts at midnight.
func TestDayStartsAtMidnight(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		o := options()
		o.Scenario, o.RPS = "day", 20
		o.Set = append(o.Set, "active_campaigns=50")
		rec := must(t, s.runner(t.TempDir()), o)
		if day := time.UnixMilli(rec.EpochMs).UTC(); day != time.Date(2030, 1, 8, 0, 0, 0, 0, time.UTC) {
			t.Error(day)
		}
		env := s.restarts[0][0].Env
		if env["DSP_LAB_TIME_SCALE"] != "60" || env["DSP_BUDGET_OPEN_WINDOW_S"] != "8" || len(s.restarts) != 2 {
			t.Error(env, len(s.restarts))
		}
	})
}
