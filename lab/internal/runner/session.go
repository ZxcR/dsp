package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
)

// session is one run while it is done.
type session struct {
	*Runner
	plan plan
	rec  *record.Record
	x    exchangeClient

	ids      map[string]string // containers of bidder and lab
	before   *reading          // before the load
	begin    *reading          // at the end of the warm-up
	end      *reading          // when the sending has ended
	steps    []stepData
	lab      []busy // of the cores of lab, at every look
	restarts []string
	traced   bool
	others   map[string]record.Service // memory of the other services
	// broken are the sources that could not be read; each is a reason.
	broken []string
}

// reading is what was read at one moment.
type reading struct {
	at      time.Time
	host    host.Sample
	metrics metrics
	// ok: the metrics of the bidder were read.
	ok bool
}

type stepData struct{ shed, lab *float64 }

type busy struct {
	at   time.Time
	busy time.Duration // of all cores of lab
}

// note tells a person where the run is.
func (s *session) note(what string, args ...any) {
	s.Log.Info(what, append([]any{"run_id", s.rec.RunID}, args...)...)
}

// fail keeps a reason once.
func (s *session) fail(format string, args ...any) {
	if text := fmt.Sprintf(format, args...); !slices.Contains(s.broken, text) {
		s.broken = append(s.broken, text)
	}
}

func (s *session) sample() (host.Sample, time.Time) {
	got, err := s.Host.Read([]string{s.ids["bidder"], s.ids["lab"]})
	if err != nil {
		s.fail("источник не прочитан: %v", err)
	}
	return got, s.Now()
}

func (s *session) read(ctx context.Context) *reading {
	r := &reading{}
	text, err := s.x.get(ctx, s.Bidder+"/metrics")
	if err == nil {
		r.metrics, err = parseMetrics(string(text))
	}
	if err != nil {
		s.fail("метрики бидера не прочитаны: %v", err)
	}
	r.ok = err == nil
	r.host, r.at = s.sample()
	return r
}

// do brings the stand to the conditions of the scenario and gives the load.
func (s *session) do(ctx context.Context) error {
	p, rec := &s.plan, s.rec
	running, err := s.Orch.Containers(ctx)
	if err != nil {
		return err
	}
	seed := orch.Service{Name: SeedService, Image: p.Variant.Images["lab"]}
	if seed.Image == "" {
		seed.Image = imageOf(running, "lab")
	}
	s.note("writing the snapshot")
	if err := s.Orch.RunOnce(ctx, seed, p.seedArgs()); err != nil {
		return fmt.Errorf("write the snapshot: %w", err)
	}

	// The business clock of the services begins at started.
	started := s.Now().Add(startLead).Truncate(time.Millisecond)
	day := firstDay.AddDate(0, 0, 7*int(rec.Run))
	if rec.Shape != "day" {
		day = day.Add(12 * time.Hour)
	}
	scale := p.settings.Scenario.TimeScale
	restart, replaced, err := p.services(running, map[string]string{
		"DSP_LAB_RUN_ID":     rec.RunID,
		"DSP_LAB_TIME_SCALE": strconv.Itoa(scale),
		"DSP_LAB_EPOCH_MS":   strconv.FormatInt(day.UnixMilli(), 10),
		"DSP_LAB_STARTED_MS": strconv.FormatInt(started.UnixMilli(), 10),
	})
	if err != nil {
		return err
	}
	if len(replaced) > 0 {
		data, err := json.Marshal(replaced)
		if err == nil {
			err = os.WriteFile(filepath.Join(s.Runs, replacedFile), data, 0o644)
		}
		if err != nil {
			return fmt.Errorf("remember the replacements: %w", err)
		}
	}
	since := s.Now()
	s.note("restarting the services")
	if err := s.Orch.Restart(ctx, restart); err != nil {
		return fmt.Errorf("restart the services: %w", err)
	}

	containers, err := s.Orch.Containers(ctx)
	if err != nil {
		return err
	}
	rec.Images, s.ids = map[string]record.Image{}, map[string]string{}
	for _, c := range containers {
		rec.Images[c.Service] = record.Image{Ref: c.Image, ID: c.ImageID}
		if c.Service == "bidder" || c.Service == "lab" {
			s.ids[c.Service] = c.ID
		}
	}
	if s.ids["bidder"] == "" || s.ids["lab"] == "" {
		return errors.New("bidder or lab does not run after the restart")
	}
	if rec.CPUModel, err = s.Host.CPUModel(); err != nil {
		s.fail("источник не прочитан: %v", err)
	}
	first, at := s.sample()
	s.before = &reading{at: at, host: first}
	cores := s.cores()
	rec.Env.ControlBefore = s.control(ctx, cores)
	if err := ctx.Err(); err != nil {
		return err
	}

	start := started
	if least := s.Now().Add(leadLeft); start.Before(least) {
		start = least.Truncate(time.Millisecond)
		rec.Notes = append(rec.Notes, fmt.Sprintf("подготовка была дольше %v: деловое время нагрузки сдвинуто", startLead-leadLeft))
	}
	rec.EpochMs = day.Add(start.Sub(started) * time.Duration(scale)).UnixMilli()
	err = s.x.start(ctx, exchange.Request{
		Run: rec.Run, RunID: rec.RunID, Scenario: p.Scenario, Set: p.sets, Seed: p.seed,
		StartMs: start.UnixMilli(), EpochMs: rec.EpochMs, TimeScale: scale,
	})
	if err != nil {
		return fmt.Errorf("start the load: %w", err)
	}
	s.note("the load is running", "start_ms", start.UnixMilli())
	// From here an interrupt stops the load, and what was done is still read.
	steady := context.WithoutCancel(ctx)
	if err := s.load(ctx, steady, start); err != nil {
		return err
	}
	if rec.Exchange, err = s.x.result(steady); err != nil {
		return fmt.Errorf("the result of the load: %w", err)
	}
	if rec.Truth, err = s.x.totals(steady, rec.RunID); err != nil {
		rec.Truth = nil
		s.fail("truth.auctions не прочитана: %v", err)
	}
	if ctx.Err() == nil {
		rec.Env.ControlAfter = s.control(ctx, cores)
	}
	after, err := s.Orch.Containers(steady)
	if err != nil {
		s.fail("состояние контейнеров не прочитано: %v", err)
	} else {
		s.restarts = restarted(containers, after)
		s.memoryOfOthers(after)
	}
	s.searchLogs(steady, since)
	return nil
}

// memoryOfOthers is for the report alone: no verdict depends on it.
func (s *session) memoryOfOthers(list []orch.Container) {
	s.others = map[string]record.Service{}
	for _, c := range list {
		if c.Service == "bidder" || c.Service == "lab" {
			continue
		}
		got, _ := s.Host.Read([]string{c.ID})
		if g, ok := got.Groups[c.ID]; ok {
			s.others[c.Service] = record.Service{MemoryBytes: g.Memory, PeakBytes: g.Peak}
		} else {
			s.rec.Notes = append(s.rec.Notes, "память сервиса "+c.Service+" не прочитана")
		}
	}
}

// restarted names the services that are not the containers they were.
func restarted(before, after []orch.Container) []string {
	var out []string
	for _, b := range before {
		i := slices.IndexFunc(after, func(a orch.Container) bool { return a.Service == b.Service })
		if i < 0 || after[i].ID != b.ID || after[i].Started != b.Started || after[i].Restart != b.Restart {
			out = append(out, b.Service)
		}
	}
	return out
}

// cores are those of bidder and lab, the ones that are measured.
func (s *session) cores() []int {
	g := s.before.host.Groups
	cores := slices.Concat(g[s.ids["bidder"]].CPUs, g[s.ids["lab"]].CPUs)
	slices.Sort(cores)
	return slices.Compact(cores)
}

func (s *session) control(ctx context.Context, cores []int) float64 {
	rate, err := s.Control(ctx, cores)
	if err != nil && ctx.Err() == nil {
		s.fail("контрольный расчёт не выполнен: %v", err)
	}
	return rate
}

func (s *session) searchLogs(ctx context.Context, since time.Time) {
	logs := map[string][]byte{}
	for _, service := range []string{"bidder", "lab"} {
		text, err := s.Orch.Logs(ctx, service, since)
		if err != nil {
			s.fail("логи %s не прочитаны: %v", service, err)
			return
		}
		logs[service] = text
	}
	m, err := s.plan.market()
	if err != nil {
		s.fail("логи не просмотрены: %v", err)
		return
	}
	s.rec.Leaks, s.rec.LogsSearched = searchLogs(logs, m, s.plan.settings.Traffic.Users), true
}

// load looks at the run until it is over: it reads the bidder and the machine at
// the moments that matter and stops a ramp whose bidder sheds.
func (s *session) load(ctx, steady context.Context, start time.Time) error {
	scenario := s.plan.settings.Scenario
	measure := start.Add(time.Duration(scenario.Warmup))
	step := time.Duration(scenario.Load.StepDuration)
	limitMs := 0.0
	deadline := start.Add(longest)
	if stop := scenario.Load.StopWhen; stop != nil {
		limitMs = stop.P99Ms
	} else {
		deadline = measure.Add(time.Duration(scenario.Duration) + stopLimit)
		if v := scenario.Limits.P99MsMax; v != nil {
			limitMs = *v
		}
	}
	var last *reading // at the start of the step
	nextStep := measure.Add(step)
	interrupt := ctx.Done()
	timer := time.NewTimer(poll)
	defer timer.Stop()
	stopped, failures := false, 0
	stop := func() error {
		stopped = true
		if err := s.x.stop(steady); err != nil {
			return fmt.Errorf("stop the load: %w", err)
		}
		return nil
	}
	for {
		now := s.Now()
		wake := now.Add(poll)
		for _, moment := range []time.Time{measure, nextStep} {
			if moment.After(now) && moment.Before(wake) && (step > 0 || moment.Equal(measure)) {
				wake = moment
			}
		}
		timer.Reset(wake.Sub(now))
		select {
		case <-timer.C:
		case <-interrupt:
			interrupt = nil
			deadline = s.Now()
			if err := stop(); err != nil {
				return err
			}
			continue
		}
		now = s.Now()
		status, err := s.x.status(steady)
		if err != nil {
			if failures++; failures >= pollFailures {
				_ = stop()
				return fmt.Errorf("lab exchange stopped answering: %w", err)
			}
			continue
		}
		failures = 0
		if status.RunID != s.rec.RunID {
			return errors.New("lab exchange lost the run: it was restarted")
		}
		running := status.State == exchange.StateRunning || status.State == exchange.StatePreparing
		if running && s.begin == nil && !now.Before(measure) && !stopped {
			s.begin = s.read(steady)
			last = s.begin
		}
		if running && step > 0 && last != nil && !now.Before(nextStep) && !stopped {
			cur := s.read(steady)
			data := s.step(last, cur)
			s.steps = append(s.steps, data)
			last, nextStep = cur, nextStep.Add(step)
			if data.shed != nil && *data.shed > maxShed {
				if err := stop(); err != nil {
					return err
				}
			}
		}
		if running && s.begin != nil {
			got, at := s.sample()
			s.lab = append(s.lab, busy{at, s.labBusyTime(got)})
			s.trace(steady, status.RecentP99Us, limitMs)
		}
		if !running && s.begin != nil && s.end == nil {
			s.end = s.read(steady)
		}
		switch status.State {
		case exchange.StateDone, exchange.StateFailed:
			return nil
		}
		if now.After(deadline.Add(stopLimit)) {
			return errors.New("the load did not end in time")
		}
		if now.After(deadline) && !stopped {
			s.fail("нагрузка не кончилась в срок и остановлена")
			if err := stop(); err != nil {
				return err
			}
		}
	}
}

// labBusyTime is the busy time of the cores of lab since the start of the
// machine.
func (s *session) labBusyTime(sample host.Sample) time.Duration {
	var sum time.Duration
	for _, core := range s.before.host.Groups[s.ids["lab"]].CPUs {
		sum += sample.Cores[core].Busy
	}
	return sum
}

func (s *session) labShare(busy, over time.Duration) *float64 {
	n := len(s.before.host.Groups[s.ids["lab"]].CPUs)
	if n == 0 || over <= 0 {
		return nil
	}
	share := float64(busy) / float64(over) / float64(n)
	return &share
}

// step is what one step of a ramp did to the bidder and to the cores of lab.
func (s *session) step(from, to *reading) stepData {
	data := stepData{lab: s.labShare(s.labBusyTime(to.host)-s.labBusyTime(from.host), to.at.Sub(from.at))}
	a, okA := from.metrics.shed()
	b, okB := to.metrics.shed()
	requests := to.metrics.requests - from.metrics.requests
	if !from.ok || !to.ok || !okA || !okB || requests <= 0 || b < a {
		s.fail("доля shed ступени не измерена")
		return data
	}
	share := (b - a) / requests
	data.shed = &share
	return data
}

// trace saves the flight recorder of the bidder once a run, when the p99 of the
// last 10 seconds is above the limit of the scenario.
func (s *session) trace(ctx context.Context, p99Us int64, limitMs float64) {
	if s.traced || limitMs <= 0 || p99Us == 0 || (p99Us > 0 && float64(p99Us) <= limitMs*1000) {
		return
	}
	s.traced = true // once a run, also if it fails
	const file = "trace.out"
	data, err := s.x.get(ctx, s.Bidder+"/debug/flightrecorder")
	if err == nil {
		err = os.WriteFile(filepath.Join(s.Runs, s.rec.RunID, file), data, 0o644)
	}
	if err != nil {
		s.rec.Notes = append(s.rec.Notes, "трасса бидера не сохранена: "+err.Error())
		return
	}
	s.rec.Trace = file
}
