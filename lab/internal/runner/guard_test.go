package runner

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
)

// run does one run of a stand that was prepared by the test.
func run(t *testing.T, prepare func(s *stand), check func(t *testing.T, s *stand, rec *record.Record)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		prepare(s)
		check(t, s, must(t, s.runner(t.TempDir()), options()))
	})
}

// A bidder that bids on nothing answers fast and does no work.
func TestNoBidsDoNotPass(t *testing.T) {
	t.Parallel()
	for name, what := range map[string]reply{"204": {nobid: true}, "shed": {shed: true}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run(t, func(s *stand) { s.answer = func(int, *asked) reply { return what } },
				func(t *testing.T, _ *stand, rec *record.Record) {
					checks := record.Verify(rec, "")
					if checks.Passed() || record.Verify(rec, "latency").Passed() {
						t.Error("a bidder without a bid passes", rec.Invalid)
					}
					res := record.NewResult(rec)
					if res.Passed || !strings.Contains(record.Markdown(res), "ни одной ставки в замере") {
						t.Error(record.Markdown(res))
					}
				})
		})
	}
}

// Another one stops the load: a part of the run was measured.
func TestForeignStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.answer = func(n int, _ *asked) reply {
			if n == 1500 {
				if err := s.manager.Stop(); err != nil {
					t.Error(err)
				}
			}
			return reply{}
		}
		rec := must(t, s.runner(t.TempDir()), options())
		refused(t, rec, "нагрузку остановил не lab run")
	})
}

// No call of the Orchestrator holds lab run for ever.
func TestHangingCallsReturn(t *testing.T) {
	t.Parallel()
	for call, want := range map[string]string{
		"containers": "docker compose", "import": "import the campaigns", "restart": "restart the services", "logs": "логи bidder не прочитаны",
	} {
		t.Run(call, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, runs := newStand(t), t.TempDir()
				s.hangs = call
				began := time.Now()
				rec, err := s.runner(runs).Run(t.Context(), options())
				if took := time.Since(began); took > 30*time.Minute {
					t.Error("too long:", took)
				}
				switch call {
				case "logs":
					if err != nil {
						t.Fatal(err)
					}
					refused(t, rec, want)
				default:
					if err == nil || !strings.Contains(err.Error(), want) {
						t.Fatal(err)
					}
					refused(t, rec, "прогон не состоялся")
				}
			})
		})
	}
}

// The replacements of a killed run are not undone over what was deployed since.
func TestRestoreLeavesANewDeployment(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		variant []string
		now     deployed
		back    bool
	}{
		"another image":                 {[]string{"image.bidder=pgo"}, deployed{image: "dsp-bidder:v2"}, false},
		"the image of the variant anew": {[]string{"image.bidder=pgo"}, deployed{image: "dsp-bidder:pgo"}, false},
		"variables, deployed anew":      {[]string{"env.bidder.GOGC=400"}, deployed{image: "dsp-bidder:v1"}, false},
		"another image with the mark":   {[]string{"image.bidder=pgo"}, deployed{image: "dsp-bidder:v2", mark: "1"}, false},
		"as the run left it":            {[]string{"image.bidder=pgo"}, deployed{image: "dsp-bidder:pgo", mark: "1"}, true},
		"variables as the run left it":  {[]string{"env.bidder.GOGC=400"}, deployed{image: "dsp-bidder:v1", mark: "1"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s, runs := newStand(t), t.TempDir()
				// The restart of the variant fails and so does the way back, as
				// if lab run was killed with the replacements in place.
				s.failRestart = func([]orch.Service) error { return errors.New("docker compose up: exit status 1") }
				o := options()
				var err error
				if o.Variant, err = ParseVariant(tc.variant); err != nil {
					t.Fatal(err)
				}
				if _, err := s.runner(runs).Run(t.Context(), o); err == nil {
					t.Fatal("no error")
				}
				s.failRestart, s.restarts, s.calls = nil, nil, nil
				s.deployed["bidder"] = tc.now
				rec := must(t, s.runner(runs), options())
				first := s.calls[1]
				note := strings.Contains(strings.Join(rec.Notes, "\n"), "не откатывались: bidder")
				if tc.back {
					if first != "restart bidder" || note || s.restarts[0][0].Image != "dsp-bidder:v1" {
						t.Error(s.calls, rec.Notes)
					}
				} else if strings.HasPrefix(first, "restart") || !note || s.restarts[0][0].Image != tc.now.image {
					t.Error(s.calls, rec.Notes, s.restarts[0])
				}
				if _, err := os.Stat(filepath.Join(runs, replacedFile)); !os.IsNotExist(err) {
					t.Error("the file stays", err)
				}
			})
		})
	}
}

// A table with a row or a won row less than the exchange says.
func TestRowsAgainstTheExchange(t *testing.T) {
	t.Parallel()
	for _, hide := range []string{"row", "won"} {
		t.Run(hide, func(t *testing.T) {
			t.Parallel()
			run(t, func(s *stand) { s.table.hide = hide }, func(t *testing.T, _ *stand, rec *record.Record) {
				refused(t, rec, "не сходятся с биржей")
			})
		})
	}
}

// bidder on a thread and lab on the other thread of one physical core.
func TestSiblingsAreNotApart(t *testing.T) {
	t.Parallel()
	run(t, func(s *stand) {
		s.machine = func(m *machineState, since time.Duration) {
			m.bidderCPUs, m.labCPUs = "0", "1"
			m.cores = []time.Duration{since, since / 5, 0, 0, 0, 0, 0, 0}
		}
	}, func(t *testing.T, _ *stand, rec *record.Record) {
		refused(t, rec, "нет своих ядер")
	})
	siblings := map[int][]int{0: {0, 1}, 1: {0, 1}, 2: {2, 3}}
	if apart([]int{0}, []int{1}, siblings) || apart([]int{2}, []int{2}, nil) || !apart([]int{0, 1}, []int{2}, siblings) {
		t.Error("apart")
	}
}

// The columns of user time miss half of what the containers used; idle does not.
func TestTicksThatMissTime(t *testing.T) {
	t.Parallel()
	missing := func(foreign time.Duration) func(s *stand) {
		return func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) {
				m.ticksSeen = 0.5
				m.cores[0] += since / foreign
			}
		}
	}
	run(t, missing(1000), func(t *testing.T, _ *stand, rec *record.Record) {
		if f, b := rec.Env.ForeignShare, rec.Env.LabBusyShare; f == nil || *f < -0.01 || *f > 0.01 ||
			b == nil || *b < 0.08 || *b > 0.12 || len(rec.Invalid) > 0 {
			t.Error(f, b, rec.Invalid)
		}
	})
	// A third of a core of the four: about 8 %, which user time would hide.
	run(t, missing(3), func(t *testing.T, _ *stand, rec *record.Record) {
		refused(t, rec, "чужая нагрузка")
		if f := rec.Env.ForeignShare; f == nil || *f < 0.07 || *f > 0.1 {
			t.Error(f)
		}
	})
}

// A source that says less than nothing is broken, not quiet.
func TestBrokenSources(t *testing.T) {
	t.Parallel()
	// The containers used more than their cores were busy.
	run(t, func(s *stand) {
		s.machine = func(m *machineState, since time.Duration) { m.cpu["bidder1"] = since * 3 / 2 }
	}, func(t *testing.T, _ *stand, rec *record.Record) {
		refused(t, rec, "контейнеры заняли")
	})
	// The cores of lab were idle for longer than the time that passed.
	run(t, func(s *stand) {
		s.machine = func(m *machineState, since time.Duration) { m.idleMore[2], m.idleMore[3] = since/5, since/5 }
	}, func(t *testing.T, _ *stand, rec *record.Record) {
		refused(t, rec, "простаивали дольше")
	})
}

// Other programs of the machine swap: the number is told, the run counts.
func TestSwapOfTheMachineAlone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.machine = func(m *machineState, since time.Duration) {
			if since > 45*time.Second {
				m.swap = 352
			}
		}
		rec := must(t, s.runner(runs), options())
		pages := rec.Env.ContainerSwapPages
		if rec.Env.SwapPages != 352 || pages["bidder"] != 0 || pages["lab"] != 0 || len(pages) != 2 ||
			len(rec.Invalid) > 0 || !record.Verify(rec, "").Passed() {
			t.Error(pages, rec.Env.SwapPages, rec.Invalid)
		}
		report, err := os.ReadFile(filepath.Join(runs, rec.RunID, record.ReportFile))
		if err != nil || !strings.Contains(string(report), "| Страниц swap всей машины | 352 |") {
			t.Error(err, string(report))
		}
		result, err := os.ReadFile(filepath.Join(runs, rec.RunID, record.ResultFile))
		if err != nil || !strings.Contains(string(result), `"swap_pages": 352`) {
			t.Error(err, string(result))
		}
	})
}

// A few pages of bidder and lab are told and spoil nothing, one page more than a
// thousandth of the requests does. The pages of both count together.
func TestSwapOfAThousandthOfTheRequests(t *testing.T) {
	t.Parallel()
	swapped := func(bidder, lab uint64) func(*stand) {
		return func(s *stand) {
			s.machine = func(m *machineState, since time.Duration) {
				if since > 45*time.Second {
					m.ctrSwap["bidder1"], m.ctrSwap["lab1"] = bidder, lab
				}
			}
		}
	}
	var most uint64
	run(t, swapped(1, 1), func(t *testing.T, _ *stand, rec *record.Record) {
		pages := rec.Env.ContainerSwapPages
		if pages["bidder"] != 1 || pages["lab"] != 1 || len(rec.Invalid) > 0 || !record.Verify(rec, "").Passed() {
			t.Error(pages, rec.Invalid)
		}
		most = rec.Exchange.Total.Sent / 1000
	})
	if most < 2 {
		t.Fatal("too few requests to tell the limit", most)
	}
	run(t, swapped(1, most-1), func(t *testing.T, _ *stand, rec *record.Record) {
		if len(rec.Invalid) > 0 {
			t.Error(rec.Invalid)
		}
	})
	run(t, swapped(1, most), func(t *testing.T, _ *stand, rec *record.Record) {
		refused(t, rec, "больше 0.1 %")
	})
	// Without requests no page is allowed.
	if swapSpoils(0, 0) || !swapSpoils(1, 0) || !swapSpoils(1, 999) || swapSpoils(1, 1000) {
		t.Error("the edges of the limit")
	}
}

// steady fails when more than a hundredth of the requests are shed; spike and
// the rest only show the share.
func TestShedLimitOfSteady(t *testing.T) {
	t.Parallel()
	sheds := func(every int) func(int, *asked) reply {
		return func(n int, _ *asked) reply { return reply{shed: n%every == 0} }
	}
	run(t, func(s *stand) { s.answer = sheds(50) }, func(t *testing.T, _ *stand, rec *record.Record) {
		checks := record.Verify(rec, "")
		if len(rec.Invalid) != 0 || checks.Passed() || record.Verify(rec, "latency").Passed() {
			t.Error(rec.Invalid, checks)
		}
		other := *rec
		other.RunID += "0"
		if c, err := record.Compare([]*record.Record{rec}, []*record.Record{&other}); err != nil || len(c.Used) != 0 {
			t.Error(err, c)
		}
	})
	run(t, func(s *stand) { s.answer = sheds(200) }, func(t *testing.T, _ *stand, rec *record.Record) {
		if !record.Verify(rec, "").Passed() {
			t.Error(rec.Invalid, record.Verify(rec, ""))
		}
	})
	run(t, func(s *stand) { s.noShedSeries = true }, func(t *testing.T, _ *stand, rec *record.Record) {
		if rec.Bidder.ShedShare != nil || record.Verify(rec, "").Passed() {
			t.Error("a share that was not read passes", rec.Invalid)
		}
	})
	spike := Options{Scenario: "spike", RPS: 100, Duration: "40s", Set: []string{
		"warmup=5s", "seed.campaigns=100", "seed.advertisers=10", "load.spike_at=10s", "load.spike_duration=5s",
	}}
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.answer = sheds(50)
		rec := must(t, s.runner(t.TempDir()), spike)
		if rec.Limits.ShedShareMax != nil || rec.Bidder.ShedShare == nil {
			t.Error(rec.Limits.ShedShareMax, rec.Bidder.ShedShare)
		}
	})
}

// A storage at its limit is warned about and does not spoil the run.
func TestMemoryLimitOfAnotherService(t *testing.T) {
	t.Parallel()
	run(t, func(s *stand) {
		s.machine = func(m *machineState, since time.Duration) { m.atLimit["kafka1"] = uint64(since / (40 * time.Second)) }
	}, func(t *testing.T, _ *stand, rec *record.Record) {
		warned := slices.ContainsFunc(rec.Notes, func(n string) bool { return strings.Contains(n, "контейнер kafka упирался") })
		if len(rec.Invalid) > 0 || !record.Verify(rec, "").Passed() || !warned {
			t.Error(rec.Invalid, rec.Notes)
		}
	})
}

// The market is made only when the logs hold something that may be a user.
func TestMarketIsBuiltOnDemand(t *testing.T) {
	t.Parallel()
	build := func() (*market.Model, error) { return nil, errors.New("built") }
	logs := map[string][]byte{"bidder": []byte("nothing here 0123abc\n")}
	if leaks, err := searchLogs(logs, build, 10); err != nil || len(leaks) != 0 {
		t.Error(leaks, err)
	}
	logs["lab"] = []byte("user 0123456789abcdef0123456789abcdef\n")
	if _, err := searchLogs(logs, build, 10); err == nil {
		t.Error("not built")
	}
}

// Two pairs say nothing about a difference: lab ab fails like lab compare.
func TestABWithoutAConclusion(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		variant, err := ParseVariant([]string{"env.bidder.GOGC=400"})
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.runner(t.TempDir()).AB(t.Context(), options(), 2, variant)
		if err != nil || got.Failed() {
			t.Fatal(err)
		}
		if got.Compared.Concluded() || got.OK() {
			t.Errorf("%+v", got.Compared)
		}
	})
}

// A build after "make up" has moved the tag of the running image: the run, and
// the way back, restart the image that runs and not the new one.
func TestRestartsTheImageThatRuns(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newStand(t)
		s.built = map[string]string{"dsp-bidder:v1": "sha256:newer", "dsp-lab:v1": "sha256:newer-lab"}
		o := options("bidder.top_k=10")
		rec := must(t, s.runner(t.TempDir()), o)
		if len(rec.Invalid) != 0 {
			t.Fatal(rec.Invalid)
		}
		if got := s.restarts[0][0].Image; got != "sha256:bidder" {
			t.Error("the run restarts", got)
		}
		if got := s.restarts[1][0].Image; got != "sha256:bidder" {
			t.Error("the way back restarts", got)
		}
		if got := s.restarts[0][2]; got.Name != "lab" || got.Image != "sha256:lab" {
			t.Error("the run restarts", got)
		}
	})
}

// The tag moved between the run and the way back after a kill.
func TestRestoreOfAMovedTag(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.failRestart = func([]orch.Service) error { return errors.New("docker compose up: exit status 1") }
		if _, err := s.runner(runs).Run(t.Context(), options("bidder.top_k=10")); err == nil {
			t.Fatal("no error")
		}
		s.failRestart, s.restarts = nil, nil
		s.built = map[string]string{"dsp-bidder:v1": "sha256:newer"}
		must(t, s.runner(runs), options())
		if got := s.restarts[0][0].Image; got != "sha256:bidder" {
			t.Error("the way back restarts", got)
		}
	})
}

// The image to go back to was pruned: the error says which file holds the run
// back and what to do.
func TestRestoreWithoutTheOldImage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.failRestart = func([]orch.Service) error { return errors.New("docker compose up: exit status 1") }
		o := options()
		var err error
		if o.Variant, err = ParseVariant([]string{"image.bidder=pgo"}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.runner(runs).Run(t.Context(), o); err == nil {
			t.Fatal("no error")
		}
		s.failRestart, s.restarts = nil, nil
		path := filepath.Join(runs, replacedFile)
		// Pruned with its tag, and pruned after its tag moved to a new build.
		for _, gone := range []struct {
			absent []string
			built  map[string]string
		}{
			{absent: []string{"dsp-bidder:v1", "sha256:bidder"}},
			{absent: []string{"sha256:bidder"}, built: map[string]string{"dsp-bidder:v1": "sha256:newer"}},
		} {
			s.absent, s.built = gone.absent, gone.built
			_, err := s.runner(runs).Run(t.Context(), options())
			if err == nil {
				t.Fatal("no error without", gone.absent)
			}
			for _, part := range []string{path, "make deploy SVC=bidder", "delete", "sha256:bidder"} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("%q does not say %q", err, part)
				}
			}
			if len(s.restarts) != 0 {
				t.Error("restarted", s.restarts)
			}
		}
		if _, err := os.Stat(path); err != nil {
			t.Error("the replacements are forgotten", err)
		}
	})
}

// An image of the variant that is not there is told before the stand is touched.
func TestMissingImageOfTheVariant(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.absent = []string{"dsp-bidder:pgo"}
		o := options()
		variant, err := ParseVariant([]string{"image.bidder=pgo"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.runner(runs).AB(t.Context(), o, 3, variant); err == nil || !strings.Contains(err.Error(), "dsp-bidder:pgo") {
			t.Error(err)
		}
		o.Variant = variant
		if rec, err := s.runner(runs).Run(t.Context(), o); err == nil || rec != nil {
			t.Error(err)
		}
		if len(s.calls) != 0 || len(s.exchanges) != 0 {
			t.Error(s.calls, len(s.exchanges))
		}
	})
}
