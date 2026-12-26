package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/seed"
)

// session is one run while it is done.
type session struct {
	*Runner
	plan plan
	rec  *record.Record
	x    exchangeClient

	ids     map[string]string // containers of bidder and lab
	running []orch.Container  // all containers of the run
	before  *reading          // before the load
	begin   *reading          // at the end of the warm-up
	end     *reading          // when the sending has ended
	steps   []stepData
	lab     []idleAt // of the cores of lab, at every look
	// windows are the readings of the cgroup of lab at the borders of the
	// windows inside the measurement.
	windows []labAt
	// nextBorder is the earliest moment of the next border, zero if there is
	// none; after lastBorder the rest of the measurement makes no window of
	// its own.
	nextBorder time.Time
	lastBorder time.Time
	restarts   []string
	traced     bool
	others     map[string]record.Service // memory of the other services
	// idle are the counters of the other containers before the load.
	idle map[string]host.Cgroup
	// stopped: lab run itself has stopped the load.
	stopped bool
	// driver does the edits and the pause of a scenario with control; nil
	// without one.
	driver *driver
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
	// others are the cgroups of the containers that are not measured, read at
	// the start and the end of the measurement; what cannot be read is missing.
	others map[string]host.Cgroup
}

type stepData struct{ shed, lab *float64 }

type labAt struct {
	at   time.Time
	host host.Sample
}

type idleAt struct {
	at   time.Time
	idle time.Duration // of all cores of lab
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
	running, err := s.stand().Containers(ctx)
	if err != nil {
		return err
	}
	// Restarted programs run the images they ran, not what their tags name now.
	running = s.asRunning(ctx, running)
	s.note("importing the campaigns into control")
	seeded, err := s.seed(ctx)
	if err != nil {
		return fmt.Errorf("import the campaigns: %w", err)
	}
	if err := s.prepareDriver(ctx, seeded); err != nil {
		return fmt.Errorf("prepare the edits and the pause: %w", err)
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
	if len(replaced.Services) > 0 {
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
	if err := s.stand().Restart(ctx, restart); err != nil {
		return fmt.Errorf("restart the services: %w", err)
	}

	containers, err := s.stand().Containers(ctx)
	if err != nil {
		return err
	}
	s.running = containers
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
	s.idle = s.otherGroups(containers)
	cores := s.cores()
	before := s.control(ctx, cores)
	rec.Env.ControlBefore, rec.Env.ControlBeforeMedian = before.Rate, before.Median
	if err := ctx.Err(); err != nil {
		return err
	}

	start := started
	if least := s.Now().Add(leadLeft); start.Before(least) {
		start = least.Truncate(time.Millisecond)
		rec.Notes = append(rec.Notes, fmt.Sprintf("подготовка была дольше %v: деловое время нагрузки сдвинуто", startLead-leadLeft))
	}
	rec.EpochMs = day.Add(start.Sub(started) * time.Duration(scale)).UnixMilli()
	// Until the load is over: the calculation after it is made as the one before.
	release := sync.OnceFunc(s.confine(cores))
	defer release()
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
	err = s.loadAndDrive(ctx, steady, start)
	release()
	if err != nil {
		return err
	}
	if rec.Exchange, err = s.x.result(steady); err != nil {
		return fmt.Errorf("the result of the load: %w", err)
	}
	if rec.Exchange.Stopped && !s.stopped {
		s.fail("нагрузку остановил не lab run: замерена только часть прогона")
	}
	if rec.Truth, err = s.x.totals(steady, rec.RunID); err != nil {
		rec.Truth = nil
		s.fail("truth.auctions не прочитана: %v", err)
	}
	if ctx.Err() == nil {
		after := s.control(ctx, cores)
		rec.Env.ControlAfter, rec.Env.ControlAfterMedian = after.Rate, after.Median
	}
	after, err := s.stand().Containers(steady)
	if err != nil {
		s.fail("состояние контейнеров не прочитано: %v", err)
	} else {
		s.restarts = restarted(containers, after)
		s.memoryOfOthers(after)
	}
	s.searchLogs(steady, since)
	return nil
}

// prepareDriver reads what the edits and the pause need, before the load.
func (s *session) prepareDriver(ctx context.Context, seeded seed.Result) error {
	scenario := s.plan.settings.Scenario
	c := scenario.Control
	if c == nil {
		return nil
	}
	bids := map[uint32]int64{}
	for _, campaign := range seeded.Campaigns {
		if campaign.GetActive() {
			bids[campaign.GetId()] = campaign.GetMaxBidMicros()
		}
	}
	d := &driver{
		api: s.API, x: s.x, clock: s.Now, cpu: s.CPUTime, runID: s.rec.RunID, seed: s.plan.seed,
		perSecond: c.EditsPerS, pauses: c.Pause.Campaigns, limitMicros: s.plan.settings.Keys.GlobalMaxBidMicros,
	}
	if err := d.prepareTargets(ctx, bids); err != nil {
		return err
	}
	s.driver = d
	return nil
}

// confine keeps lab run off the cores that are measured. The check of the
// foreign load is what decides whether it was enough.
func (s *session) confine(cores []int) (restore func()) {
	if s.Confine == nil {
		return func() {}
	}
	// The other threads of those physical cores count too.
	avoid := slices.Clone(cores)
	for _, core := range cores {
		avoid = append(avoid, s.before.host.Siblings[core]...)
	}
	restore, err := s.Confine(avoid)
	if err != nil {
		s.rec.Notes = append(s.rec.Notes, "lab run не убран с ядер bidder и lab: "+err.Error())
		return func() {}
	}
	return restore
}

// loadAndDrive gives the load and, beside it, the edits and the pause. What
// they did is read after the load.
func (s *session) loadAndDrive(ctx, steady context.Context, start time.Time) error {
	d := s.driver
	if d == nil {
		return s.load(ctx, steady, start)
	}
	scenario := s.plan.settings.Scenario
	d.measure = start.Add(time.Duration(scenario.Warmup))
	d.end = d.measure.Add(time.Duration(scenario.Duration))
	d.pauseAt = d.measure.Add(time.Duration(scenario.Control.Pause.At))
	driving, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.run(driving)
	}()
	err := s.load(ctx, steady, start)
	// A load that ended early takes the edits and the pause with it.
	if err != nil || s.stopped || s.Now().Before(d.end.Add(-time.Second)) {
		cancel()
	}
	<-done
	if ctx.Err() == nil {
		s.rec.Control = d.finish(steady, scenario.Limits.PauseSMax)
	} else {
		s.rec.Control = d.finish(steady, nil)
	}
	return err
}

// otherGroups are the cgroups of the containers that are not measured; what
// cannot be read is missing and noted.
func (s *session) otherGroups(list []orch.Container) map[string]host.Cgroup {
	out := s.readOthers(list)
	for _, c := range list {
		if _, ok := out[c.Service]; !ok && c.Service != "bidder" && c.Service != "lab" {
			s.rec.Notes = append(s.rec.Notes, "память сервиса "+c.Service+" не прочитана")
		}
	}
	return out
}

// readOthers reads the cgroups of the containers that are not measured. It
// spoils nothing: no verdict depends on them.
func (s *session) readOthers(list []orch.Container) map[string]host.Cgroup {
	out := map[string]host.Cgroup{}
	for _, c := range list {
		if c.Service == "bidder" || c.Service == "lab" {
			continue
		}
		got, _ := s.Host.Read([]string{c.ID})
		if g, ok := got.Groups[c.ID]; ok {
			out[c.Service] = g
		}
	}
	return out
}

// memoryOfOthers is for the report alone: no verdict depends on it. A storage at
// its limit is warned about, as it may slow the bidder down.
func (s *session) memoryOfOthers(list []orch.Container) {
	s.others = map[string]record.Service{}
	after := s.otherGroups(list)
	for _, name := range slices.Sorted(maps.Keys(after)) {
		g := after[name]
		s.others[name] = record.Service{MemoryBytes: g.Memory, PeakBytes: g.Peak}
		if a, ok := s.idle[name]; ok && (g.AtLimit > a.AtLimit || g.OOM > a.OOM || g.OOMKill > a.OOMKill) {
			s.rec.Notes = append(s.rec.Notes, "предупреждение: контейнер "+name+" упирался в предел памяти (прогон не бракуется)")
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

func (s *session) control(ctx context.Context, cores []int) host.Speed {
	speed, err := s.Control(ctx, cores)
	if err != nil && ctx.Err() == nil {
		s.fail("контрольный расчёт не выполнен: %v", err)
	}
	return speed
}

func (s *session) searchLogs(ctx context.Context, since time.Time) {
	logs := map[string][]byte{}
	for _, service := range []string{"bidder", "control", "lab"} {
		text, err := s.stand().Logs(ctx, service, since)
		if err != nil {
			s.fail("логи %s не прочитаны: %v", service, err)
			return
		}
		logs[service] = text
	}
	leaks, err := searchLogs(logs, s.plan.market, s.plan.settings.Traffic.Users)
	if err != nil {
		s.fail("логи не просмотрены: %v", err)
		return
	}
	s.rec.Leaks, s.rec.LogsSearched = leaks, true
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
	// The trace alone may have a limit of its own: it judges nothing.
	if v := scenario.Limits.TraceP99Ms; v != nil {
		limitMs = *v
	}
	// Only a constant load is the same in all windows. A border is a window
	// after the reading that made the one before, so that a late look makes no
	// short window. The last window may be short by the lateness of the
	// readings, up to a poll.
	s.lastBorder = measure.Add(time.Duration(scenario.Duration) - record.LabWindow + poll)
	var last *reading // at the start of the step
	nextStep := measure.Add(step)
	interrupt := ctx.Done()
	timer := time.NewTimer(poll)
	defer timer.Stop()
	failures := 0
	stop := func() error {
		s.stopped = true
		if err := s.x.stop(steady); err != nil {
			return fmt.Errorf("stop the load: %w", err)
		}
		return nil
	}
	for {
		now := s.Now()
		wake := now.Add(poll)
		moments := []time.Time{measure}
		if step > 0 {
			moments = append(moments, nextStep)
		}
		if !s.nextBorder.IsZero() {
			moments = append(moments, s.nextBorder)
		}
		for _, moment := range moments {
			if moment.After(now) && moment.Before(wake) {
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
		if running && s.begin == nil && !now.Before(measure) && !s.stopped {
			s.begin = s.read(steady)
			s.begin.others = s.readOthers(s.running)
			last = s.begin
			if scenario.Load.Shape == "const" {
				s.nextBorder = s.begin.at.Add(record.LabWindow)
			}
		}
		if running && step > 0 && last != nil && !now.Before(nextStep) && !s.stopped {
			cur := s.read(steady)
			data := s.step(last, cur)
			s.steps = append(s.steps, data)
			last, nextStep = cur, nextStep.Add(step)
			if data.shed != nil && *data.shed > record.MaxShedShare {
				if err := stop(); err != nil {
					return err
				}
			}
		}
		if running && s.begin != nil {
			got, at := s.sample()
			s.lab = append(s.lab, idleAt{at, s.labIdle(got)})
			if !s.nextBorder.IsZero() && !at.Before(s.nextBorder) && !at.After(s.lastBorder) {
				s.windows = append(s.windows, labAt{at, got})
				s.nextBorder = at.Add(record.LabWindow)
			}
			s.trace(steady, status.RecentP99Us, limitMs)
		}
		if !running && s.begin != nil && s.end == nil {
			s.end = s.read(steady)
			s.end.others = s.readOthers(s.running)
		}
		switch status.State {
		case exchange.StateDone, exchange.StateFailed:
			return nil
		}
		if now.After(deadline.Add(stopLimit)) {
			return errors.New("the load did not end in time")
		}
		if now.After(deadline) && !s.stopped {
			s.fail("нагрузка не кончилась в срок и остановлена")
			if err := stop(); err != nil {
				return err
			}
		}
	}
}

// labIdle is the idle time of the cores of lab since the start of the machine.
func (s *session) labIdle(sample host.Sample) time.Duration {
	var sum time.Duration
	for _, core := range s.before.host.Groups[s.ids["lab"]].CPUs {
		sum += sample.Cores[core].Idle
	}
	return sum
}

// labShare is how busy the cores of lab were over a span in which they were idle
// for idle.
func (s *session) labShare(idle, over time.Duration) *float64 {
	n := len(s.before.host.Groups[s.ids["lab"]].CPUs)
	if n == 0 || over <= 0 {
		return nil
	}
	share := 1 - float64(idle)/float64(over)/float64(n)
	if share < -maxForeign {
		s.fail("источник сломан: ядра lab простаивали дольше, чем шёл замер (%.0f %%)", -100*share)
	}
	return &share
}

// step is what one step of a ramp did to the bidder and to the cores of lab.
func (s *session) step(from, to *reading) stepData {
	data := stepData{lab: s.labShare(s.labIdle(to.host)-s.labIdle(from.host), to.at.Sub(from.at))}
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
