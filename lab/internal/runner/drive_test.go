package runner

import (
	"context"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/controltest"
	"dsp-lab/lab/internal/record"
)

// updates is a short run of the scenario: 40 s, 20 edits a second, a pause of 5
// campaigns after 10 s with the limit of 10 s of the file.
func updates(set ...string) Options {
	return Options{
		Scenario: "updates", RPS: 100, Duration: "40s",
		Set: append([]string{
			"warmup=5s", "seed.campaigns=100", "seed.advertisers=10", "control.edits_per_s=20",
			"control.pause.at=10s", "control.pause.campaigns=5",
		}, set...),
	}
}

// busy makes campaigns 1..5 the most active ones.
func busy(n int) int {
	if n%2 == 0 {
		return 1 + (n/2)%5
	}
	return 6 + (n/2)%95
}

func drive(t *testing.T, o Options, prepare func(s *stand), check func(t *testing.T, s *stand, rec *record.Record)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.cids, s.pauseDelay = busy, 2*time.Second
		if prepare != nil {
			prepare(s)
		}
		check(t, s, must(t, s.runner(t.TempDir()), o))
	})
}

func pauseCheck(t *testing.T, rec *record.Record) record.Check {
	t.Helper()
	checks := record.Verify(rec, "pause")
	return checks[len(checks)-1]
}

func TestUpdatesRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.cids, s.pauseDelay = busy, 2*time.Second
		var logs strings.Builder
		r := s.runner(runs)
		r.Log = slog.New(slog.NewTextHandler(&logs, nil))
		var avoided []int
		restored := false
		r.Confine = func(avoid []int) (func(), error) {
			avoided = avoid
			return func() { restored = true }, nil
		}
		rec := must(t, r, updates())
		if checks := record.Verify(rec, ""); !checks.Passed() || len(rec.Invalid) > 0 {
			t.Fatalf("%+v %v", checks, rec.Invalid)
		}
		e := rec.Control.Edits
		if e.PerSecond != 20 || e.Scheduled != 800 || e.Done != 800 || e.Failed != 0 || e.Lagged != 0 {
			t.Errorf("%+v", e)
		}
		p := rec.Control.Pause
		if !p.Read || p.Asked != 5 || len(p.Campaigns) != 5 {
			t.Fatalf("%+v", p)
		}
		for _, c := range p.Campaigns {
			got, _ := s.ctl.Get(c.ID)
			// Edits went on after the pause and did not revive it.
			if c.ID > 5 || c.BidsBefore == 0 || c.BidsWithin == 0 || c.BidsAfter != 0 || c.EditsAfter == 0 ||
				got.Status != "paused" || got.Edits == 0 {
				t.Errorf("%+v %+v", c, got)
			}
		}
		if got := pauseCheck(t, rec); got.Status != record.OK || !strings.Contains(got.Detail, "худшая 1.") {
			t.Error(got)
		}
		// An edit stays within 1 % of the bid of the import.
		for id := range uint32(100) {
			c, _ := s.ctl.Get(id + 1)
			base := c.Message.MaxBidMicros
			if d := max(c.MaxBid-base, base-c.MaxBid); d*100 > base {
				t.Errorf("campaign %d: %d against %d", id+1, c.MaxBid, base)
			}
		}
		if v := rec.Control.CPUSeconds; v == nil || *v <= 0 || rec.Control.WindowS < 39 {
			t.Error("processor", v, rec.Control.WindowS)
		}
		if !slices.Equal(avoided, []int{0, 1, 2, 3, 0, 1, 0, 1, 2, 3, 2, 3}) || !restored {
			t.Error("confine", avoided, restored)
		}
		report, err := os.ReadFile(filepath.Join(runs, rec.RunID, record.ReportFile))
		if err != nil || !strings.Contains(string(report), "## Правки и пауза") ||
			!strings.Contains(string(report), "800 / 800 / 0") {
			t.Error(err, string(report))
		}
		read, err := record.Read(runs, rec.RunID)
		if err != nil || !record.Verify(read, "").Passed() {
			t.Error(err)
		}
		// The key is in no file of the run and in no line of the log.
		err = fs.WalkDir(os.DirFS(runs), ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			data, err := os.ReadFile(filepath.Join(runs, path))
			if strings.Contains(string(data), controltest.Key) {
				t.Error("the key is in", path)
			}
			return err
		})
		if err != nil || strings.Contains(logs.String(), controltest.Key) {
			t.Error(err)
		}
	})
}

// Every paused campaign is edited after its pause, also when the schedule would
// hardly draw it by chance: 1 edit a second over 1000 campaigns.
func TestPausedCampaignsAreEdited(t *testing.T) {
	t.Parallel()
	drive(t, updates("seed.campaigns=1000", "control.edits_per_s=1"), nil,
		func(t *testing.T, _ *stand, rec *record.Record) {
			for _, c := range rec.Control.Pause.Campaigns {
				if c.EditsAfter == 0 {
					t.Errorf("%+v", c)
				}
			}
			if got := pauseCheck(t, rec); got.Status != record.OK || len(rec.Invalid) > 0 {
				t.Error(got, rec.Invalid)
			}
		})
}

// One seed edits the same campaigns.
func TestEditsFollowTheSeed(t *testing.T) {
	t.Parallel()
	edited := func(seed uint64) map[string]int {
		out := map[string]int{}
		var mu sync.Mutex
		// The pause falls between two slots of the schedule: at the moment of a
		// slot it is left to chance which of the two comes first.
		o := updates("control.pause.at=10025ms")
		o.Seed = seed
		drive(t, o, func(s *stand) {
			s.ctl.Told = func(method, path string) {
				if method == http.MethodPatch {
					mu.Lock()
					out[path]++
					mu.Unlock()
				}
			}
		}, func(*testing.T, *stand, *record.Record) {})
		return out
	}
	first := edited(1)
	if len(first) < 90 || !maps.Equal(first, edited(1)) || maps.Equal(first, edited(2)) {
		t.Error("edits and seed", len(first))
	}
}

func TestPauseCheckOnTheStand(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		options Options
		fault   func(s *stand)
		want    string // "" passes
	}{
		"just inside the limit": {updates(), func(s *stand) { s.pauseDelay = 9900 * time.Millisecond }, ""},
		"just after the limit": {updates(), func(s *stand) { s.pauseDelay = 10500 * time.Millisecond },
			"ставки позже предела 10 с у 5 кампаний"},
		"a pause that does not act": {updates(), func(s *stand) { s.pauseDelay = -1 }, "bid_id "},
		"an edit revives":           {updates(), func(s *stand) { s.revive = true }, "ставки позже предела"},
		"the pause is refused": {updates(), func(s *stand) {
			s.ctl.Fail = func(_, path string) int {
				if strings.HasSuffix(path, "/pause") {
					return http.StatusServiceUnavailable
				}
				return 0
			}
		}, "пауза без ответа API у 5 кампаний"},
		"fewer campaigns bid than asked": {updates(), func(s *stand) { s.cids = func(n int) int { return 1 + n%3 } },
			"остановлено кампаний 3 из 5"},
		// Stopped 15 s into the measurement, 5 s after the pause.
		"the load ends before the limit": {updates(), func(s *stand) {
			s.answer = func(n int, _ *asked) reply {
				if n == 2000 {
					if err := s.manager.Stop(); err != nil {
						s.t.Error(err)
					}
				}
				return reply{}
			}
		}, "кончились раньше предела"},
		"the bidder stops altogether": {updates(), func(s *stand) {
			// Nothing 20 s after the first request.
			var began time.Time
			s.answer = func(int, *asked) reply {
				if began.IsZero() {
					began = time.Now()
				}
				return reply{nobid: time.Since(began) > 20*time.Second}
			}
		}, "кончились раньше предела"},
		"no other campaign bids after the pause": {updates(), func(s *stand) {
			s.cids, s.noOther = func(n int) int { return 1 + n%5 }, true
		}, "кончились раньше предела"},
		"edits are refused": {updates(), func(s *stand) {
			s.ctl.Fail = func(method, _ string) int {
				if method == http.MethodPatch {
					return http.StatusServiceUnavailable
				}
				return 0
			}
		}, "после паузы нет ни одной принятой правки у 5 кампаний"},
		"the bids are not read": {updates(), func(s *stand) { s.noBids = true }, "ставки не прочитаны"},
		"the list of the top is not read": {updates(), func(s *stand) { s.noTop = true },
			"самые активные кампании не прочитаны"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			drive(t, tc.options, tc.fault, func(t *testing.T, _ *stand, rec *record.Record) {
				got := pauseCheck(t, rec)
				if tc.want == "" {
					if got.Status != record.OK {
						t.Error(got)
					}
					return
				}
				if got.Status != record.Failed || !strings.Contains(got.Detail, tc.want) || record.Verify(rec, "").Passed() {
					t.Error(got, rec.Invalid)
				}
			})
		})
	}
}

func TestEditsThatFailOrLag(t *testing.T) {
	t.Parallel()
	patches := func(every int, code int) func(s *stand) {
		return func(s *stand) {
			var mu sync.Mutex
			n := 0
			s.ctl.Fail = func(method, _ string) int {
				mu.Lock()
				defer mu.Unlock()
				if method == http.MethodPatch {
					if n++; n%every == 0 {
						return code
					}
				}
				return 0
			}
		}
	}
	for name, tc := range map[string]struct {
		options Options
		fault   func(s *stand)
		want    string // "" is valid
	}{
		"1 % of errors":     {updates(), patches(100, 503), ""},
		"more than 1 %":     {updates(), patches(50, 503), "ошибки у 16 правок из 800"},
		"no answer at all":  {updates(), slow(time.Minute), "ошибки у "},
		"one after another": {updates("seed.campaigns=10", "seed.advertisers=10"), slow(2 * time.Second), "отставали от расписания"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			drive(t, tc.options, tc.fault, func(t *testing.T, _ *stand, rec *record.Record) {
				all := strings.Join(rec.Invalid, "; ")
				if tc.want == "" {
					if all != "" || rec.Control.Edits.Failed != 8 {
						t.Error(all, rec.Control.Edits)
					}
				} else if !strings.Contains(all, tc.want) || record.Verify(rec, "").Passed() {
					t.Error(all, rec.Control.Edits)
				}
			})
		})
	}
}

// slow makes every edit take d.
func slow(d time.Duration) func(s *stand) {
	return func(s *stand) {
		s.ctl.Delay = func(method, _ string) time.Duration {
			if method == http.MethodPatch {
				return d
			}
			return 0
		}
	}
}

// The lag of the edits is told: how much of it is the wait for the call about
// the same campaign before.
func TestLagOfEdits(t *testing.T) {
	t.Parallel()
	drive(t, updates("seed.campaigns=10", "seed.advertisers=10"), slow(2*time.Second),
		func(t *testing.T, _ *stand, rec *record.Record) {
			e := rec.Control.Edits
			if e.Lagged == 0 || e.LaggedByWait != e.Lagged || e.LagP50Us > e.LagP99Us || e.LagP99Us > e.MaxLagUs ||
				e.LagP99Us <= editLag.Microseconds() || e.MaxWaitUs != e.MaxLagUs {
				t.Errorf("%+v", e)
			}
			report := record.Markdown(record.NewResult(rec))
			for _, want := range []string{"p50 / p99 / наибольшее", "по той же кампании"} {
				if !strings.Contains(report, want) {
					t.Error("no", want)
				}
			}
		})
	sorted := make([]int64, 200)
	for i := range sorted {
		sorted[i] = int64(i + 1)
	}
	if percentile(sorted, 50) != 100 || percentile(sorted, 99) != 198 || percentile(sorted, 100) != 200 ||
		percentile(sorted[:1], 50) != 1 || percentile(nil, 99) != 0 {
		t.Error("percentile")
	}
}

// Lost answers after the limit are told and fail nothing of the pause; those
// before it are not told.
func TestUnansweredAfterThePause(t *testing.T) {
	t.Parallel()
	drive(t, updates(), func(s *stand) {
		s.answer = func(n int, _ *asked) reply { return reply{lost: n%50 == 0} }
	}, func(t *testing.T, _ *stand, rec *record.Record) {
		p, got := rec.Control.Pause, pauseCheck(t, rec)
		lost := int(rec.Exchange.Total.Errors + rec.Exchange.Warmup.Errors)
		// 100 a second, 40 s after the warm-up, the limit ends 20 s into them.
		if p.UnansweredAfter < lost/4 || p.UnansweredAfter > lost*6/10 {
			t.Error(p.UnansweredAfter, "of", lost)
		}
		if got.Status != record.OK || !strings.Contains(got.Detail,
			"запросов без ответа: "+strconv.Itoa(p.UnansweredAfter)+",") {
			t.Error(got)
		}
	})
}

// The pause and its limit must end before the load does.
func TestPauseThatCannotBeChecked(t *testing.T) {
	t.Parallel()
	r := newStand(t).runner(t.TempDir())
	for at, ok := range map[string]bool{"19999ms": true, "20s": false, "25s": false, "31s": false} {
		o := updates("control.pause.at=" + at)
		o.Duration = "30s"
		_, err := r.prepare(o)
		if ok != (err == nil) || (err != nil && !strings.Contains(err.Error(), "control.pause.at")) {
			t.Error(at, err)
		}
	}
}

// Another change between the edits: the version is read again.
func TestConflicts(t *testing.T) {
	t.Parallel()
	drive(t, updates(), func(s *stand) {
		var mu sync.Mutex
		n := 0
		s.ctl.Told = func(method, path string) {
			mu.Lock()
			defer mu.Unlock()
			if method != http.MethodGet {
				if n++; n%20 == 0 {
					id, _ := strconv.Atoi(strings.Split(path, "/")[3])
					s.ctl.Change(uint32(id))
				}
			}
		}
	}, func(t *testing.T, _ *stand, rec *record.Record) {
		if e := rec.Control.Edits; e.Conflicts < 30 || e.Failed != 0 || len(rec.Invalid) > 0 ||
			pauseCheck(t, rec).Status != record.OK {
			t.Error(e, rec.Invalid, pauseCheck(t, rec))
		}
	})
}

func TestWrongKeyOfControl(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		r := s.runner(t.TempDir())
		api := controlapi.New([]string{
			controlapi.URLSetting + "=http://control:8080", controlapi.KeySetting + "=not-the-key-of-the-stand",
		}, roundTrip(s.admin))
		api.Import = s.api().Import
		r.API = api
		rec, err := r.Run(t.Context(), updates())
		if err == nil || !strings.Contains(err.Error(), "is refused") || strings.Contains(err.Error(), "not-the-key") {
			t.Fatal(err)
		}
		refused(t, rec, "прогон не состоялся")
		if slices.Contains(s.calls, "import") || len(s.restarts) != 0 {
			t.Error(s.calls)
		}
		r.API = controlapi.New(nil, roundTrip(s.admin))
		s.calls = nil
		if rec, err := r.Run(t.Context(), updates()); rec != nil || err == nil || len(s.calls) != 0 {
			t.Error("without a key:", err, s.calls)
		}
		o := updates()
		o.Duration = "10s"
		r.API = s.api()
		if rec, err := r.Run(t.Context(), o); rec != nil || err == nil || !strings.Contains(err.Error(), "pause.at") {
			t.Error(err)
		}
	})
}

// Ctrl-C in the import, in the edits and in the pause: the services are back on
// their settings.
func TestInterruptsOfControl(t *testing.T) {
	t.Parallel()
	for name, at := range map[string]string{"import": "", "edits": "PATCH", "pause": "POST"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, runs := newStand(t), t.TempDir()
				s.cids, s.pauseDelay = busy, 2*time.Second
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if at == "" {
					s.hangs = "import"
					time.AfterFunc(time.Second, cancel)
				} else {
					s.ctl.Told = func(method, _ string) {
						if method == at {
							cancel()
						}
					}
					s.ctl.Delay = func(method, _ string) time.Duration {
						if method == at {
							return time.Second
						}
						return 0
					}
				}
				o := updates("bidder.top_k=10")
				var err error
				if o.Variant, err = ParseVariant([]string{"env.control.GOGC=50"}); err != nil {
					t.Fatal(err)
				}
				rec, _ := s.runner(runs).Run(ctx, o)
				if rec == nil || !rec.Interrupted || record.Verify(rec, "").Passed() {
					t.Fatal(rec)
				}
				if at == "" {
					if len(s.restarts) != 0 {
						t.Error(s.restarts)
					}
				} else {
					back := s.restarts[len(s.restarts)-1]
					if len(back) != 2 || back[0].Name != "bidder" || back[1].Name != "control" || back[0].Env != nil ||
						back[1].Env != nil {
						t.Errorf("%+v", back)
					}
					if got := pauseCheck(t, rec); got.Status != record.Failed {
						t.Error(got)
					}
					if state := s.manager.Status().State; state != "done" {
						t.Error("the load is", state)
					}
				}
				if _, err := os.Stat(filepath.Join(runs, replacedFile)); !os.IsNotExist(err) {
					t.Error("the file stays", err)
				}
			})
		})
	}
}

// A key that the import refuses: the run does not take place, and its record and
// report say why without the key. The refusal is that of the real importer.
func TestImportRefusedInTheRecord(t *testing.T) {
	t.Parallel()
	fake := controltest.New(time.Now)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := fake.Serve(l)
	_, refusal := controlapi.GRPC(l.Addr().String(), controltest.ClientKey)(t.Context(), nil)
	stop()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.failSeed = refusal
		dir := t.TempDir()
		rec, err := s.runner(dir).Run(t.Context(), updates())
		if err == nil || !strings.Contains(err.Error(), "is refused (PermissionDenied)") {
			t.Fatal(err)
		}
		refused(t, rec, "is refused (PermissionDenied)")
		files := 0
		err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			files++
			data, err := os.ReadFile(path)
			for _, key := range []string{controltest.Key, controltest.ClientKey} {
				if strings.Contains(string(data), key) {
					t.Error("the key is in", path)
				}
			}
			return err
		})
		if err != nil || files == 0 {
			t.Error(err, files)
		}
	})
}
