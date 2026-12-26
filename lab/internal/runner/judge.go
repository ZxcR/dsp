package runner

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/record"
)

// judge turns what was read into the record and says whether the measurement
// counts.
func (s *session) judge() {
	rec := s.rec
	// measurement are the reasons about the measurement, not about the work of
	// the system: a machine without cores of its own may be allowed them.
	var measurement []string
	bad := func(format string, args ...any) { measurement = append(measurement, fmt.Sprintf(format, args...)) }
	res := rec.Exchange
	for _, reason := range resReasons(res) {
		if strings.HasPrefix(reason, exchange.ReasonBehind) {
			measurement = append(measurement, "отставание генератора: "+reason)
		} else {
			s.fail("биржа: %s", reason)
		}
	}
	s.judgeRows()
	for _, service := range s.restarts {
		s.fail("перезапуск сервиса %s во время прогона", service)
	}
	if rec.Interrupted {
		s.fail("прогон прерван")
	}
	s.judgeMachine(bad)
	s.judgeBidder()
	s.judgeEdits(bad)
	s.judgeRamp(bad)

	if rec.Unmeasured = !rec.Pinned && s.before != nil && s.plan.AllowUnpinned; rec.Unmeasured {
		rec.NotEnforced = append([]string{"у bidder и lab нет своих ядер"}, measurement...)
	} else {
		rec.Invalid = append(rec.Invalid, measurement...)
	}
	rec.Invalid = append(rec.Invalid, s.broken...)
	if rec.Ramp != nil {
		// What spoils the whole run spoils the steps that passed, unlike a
		// generator that was behind at a later step.
		rec.Ramp.LastOKValid = rec.Ramp.LastOKValid && !rec.Unmeasured && len(s.broken) == 0 &&
			!strings.Contains(strings.Join(rec.Invalid, "\n"), wholeRun)
	}
}

// wholeRun marks the reasons of the machine, which are about all steps.
const wholeRun = "(весь прогон)"

func resReasons(res *exchange.Result) []string {
	if res == nil {
		return nil
	}
	return res.InvalidReasons
}

// judgeRows: each sent request of the measurement has its row.
func (s *session) judgeRows() {
	res, t := s.rec.Exchange, s.rec.Truth
	if res == nil {
		return
	}
	if res.Run != s.rec.Run || res.Campaigns != s.plan.settings.Keys.Seed.Campaigns {
		s.fail("биржа работала с другими настройками: прогон %d и %d кампаний", res.Run, res.Campaigns)
	}
	if p := res.Truth.Problem(); p != "" {
		s.fail("потеряны строки truth.auctions: %s", p)
	}
	if t != nil && (t.Rows != res.Total.Sent || t.Won != res.Total.Won || t.Invalid != res.Total.Invalid ||
		t.Timeout != res.Total.Timeout) {
		s.fail("строки truth.auctions не сходятся с биржей: %d строк и %d побед против %d запросов и %d побед",
			t.Rows, t.Won, res.Total.Sent, res.Total.Won)
	}
}

func (s *session) judgeMachine(bad func(string, ...any)) {
	rec := s.rec
	if s.before == nil {
		return
	}
	bidder, lab := s.before.host.Groups[s.ids["bidder"]], s.before.host.Groups[s.ids["lab"]]
	all := len(s.before.host.Cores)
	rec.Pinned = len(bidder.CPUs) > 0 && len(lab.CPUs) > 0 && len(bidder.CPUs) < all && len(lab.CPUs) < all &&
		apart(bidder.CPUs, lab.CPUs, s.before.host.Siblings)
	if !rec.Pinned && !s.plan.AllowUnpinned {
		bad("у bidder и lab нет своих ядер %s", wholeRun)
	}
	if before, after := rec.Env.ControlBefore, rec.Env.ControlAfter; before > 0 && after > 0 {
		diff := math.Abs(after-before) / before
		rec.Env.ControlDiff = &diff
		if diff > maxControlDiff {
			bad("контрольный расчёт разошёлся на %.1f %% %s", 100*diff, wholeRun)
		}
	}
	end := s.end
	if end == nil || s.begin == nil {
		if rec.Exchange != nil {
			s.fail("замер не начался или не кончился: машина не прочитана")
		}
		return
	}
	first, last := s.before.host, end.host
	rec.Env.SwapPages = last.SwapPages - min(first.SwapPages, last.SwapPages)
	rec.Env.ContainerSwapPages = map[string]uint64{}
	rec.Env.Services = map[string]record.Service{}
	maps.Copy(rec.Env.Services, s.others)
	for name, service := range rec.Env.Services {
		service.CPUSeconds = s.cpuSeconds(name, name, s.begin.others, end.others)
		rec.Env.Services[name] = service
	}
	var used time.Duration
	for _, name := range []string{"bidder", "lab"} {
		id := s.ids[name]
		a, b, to := first.Groups[id], s.begin.host.Groups[id], last.Groups[id]
		rec.Env.ContainerSwapPages[name] = to.SwapPages - min(a.SwapPages, to.SwapPages)
		if to.AtLimit > a.AtLimit || to.OOM > a.OOM || to.OOMKill > a.OOMKill {
			bad("контейнер %s упёрся в предел памяти %s", name, wholeRun)
		}
		used += to.CPU - b.CPU
		rec.Env.Services[name] = record.Service{
			CPUSeconds: s.cpuSeconds(name, id, s.begin.host.Groups, last.Groups), MemoryBytes: to.Memory, PeakBytes: to.Peak,
		}
	}
	if rec.Exchange != nil {
		if pages, sent := swapPagesOfTheRule(rec.Env), rec.Exchange.Total.Sent; swapSpoils(pages, sent) {
			bad("swap у контейнеров bidder и lab: %d страниц на %d запросов, больше %.1f %% %s",
				pages, sent, 100.0/requestsPerSwapPage, wholeRun)
		}
	}
	s.judgeWindows(bad)
	if !rec.Pinned {
		return
	}
	window := end.at.Sub(s.begin.at)
	cores := s.cores()
	// Busy is all that was not idle: see host.Core.
	capacity := window * time.Duration(len(cores))
	taken := capacity
	for _, c := range cores {
		taken -= last.Cores[c].Idle - s.begin.host.Cores[c].Idle
	}
	if capacity > 0 {
		foreign := float64(taken-used) / float64(capacity)
		rec.Env.ForeignShare = &foreign
		switch {
		case foreign > maxForeign:
			bad("чужая нагрузка на ядрах bidder и lab: %.1f %% %s", 100*foreign, wholeRun)
		case foreign < -maxForeign:
			s.fail("источник сломан: контейнеры заняли на %.1f %% больше, чем были заняты их ядра", -100*foreign)
		}
	}
	// The steps of a ramp are told one by one.
	if len(s.steps) == 0 && s.plan.settings.Scenario.Load.Shape != "step" {
		rec.Env.LabBusyShare = s.busiest(s.begin, end)
		if v := rec.Env.LabBusyShare; v != nil && *v > maxLabBusy {
			bad("ядра lab заняты на %.0f %%: задержка генератора неотличима от задержки бидера %s", 100**v, wholeRun)
		}
		return
	}
	for i, step := range s.steps {
		if step.lab == nil {
			continue
		}
		if rec.Env.LabBusyShare == nil || *step.lab > *rec.Env.LabBusyShare {
			rec.Env.LabBusyShare = step.lab
		}
		if *step.lab > maxLabBusy {
			bad("ядра lab заняты на %.0f %% на ступени %d", 100**step.lab, i+1)
		}
	}
}

// judgeWindows looks for interference inside a run of a constant load. A run
// whose load was stopped or whose lab was restarted is invalid without it. A run
// too short to be judged says so in its notes and keeps its verdict; one that is
// long enough and has too few windows all the same is invalid.
func (s *session) judgeWindows(bad func(string, ...any)) {
	rec := s.rec
	res := rec.Exchange
	if res == nil || rec.Shape != "const" || res.Stopped || slices.Contains(s.restarts, "lab") {
		return
	}
	windows, ok := s.labWindows()
	rec.Env.LabWindowsUs = windows
	planned := int(time.Duration(s.plan.settings.Scenario.Duration) / record.LabWindow)
	if planned >= record.MinLabWindows && !ok {
		bad("помехи по ходу нагрузки проверить нечем: процессор lab по окнам не прочитан %s", wholeRun)
		return
	}
	if planned < record.MinLabWindows {
		rec.Notes = append(rec.Notes, fmt.Sprintf("помехи внутри прогона не проверялись: нужно окон от %v не меньше %d",
			record.LabWindow, record.MinLabWindows))
		return
	}
	if len(windows) < record.MinLabWindows {
		bad("помехи по ходу нагрузки проверить нечем: получилось окон %d, а нужно не меньше %d: "+
			"lab run читал счётчики с опозданием %s", len(windows), record.MinLabWindows, wholeRun)
		return
	}
	if i, median, spoiled := spoiledWindow(windows); spoiled {
		bad("процессор lab на запрос в окне %d из %d выше медианы прогона на %.1f %% (%.1f против %.1f мкс) при пределе %g %%: "+
			"машине мешали %s", i+1, len(windows), 100*(windows[i]-median)/median, windows[i], median,
			100*record.MaxLabWindowExcess, wholeRun)
	}
}

// labWindows is the processor time of lab for a request in each window of the
// measurement: the time of its cgroup between two borders over the requests that
// the exchange has sent between them. False if one of them cannot be told.
func (s *session) labWindows() ([]float64, bool) {
	res := s.rec.Exchange
	start := time.UnixMilli(res.StartMs)
	points := append([]labAt{{s.begin.at, s.begin.host}}, s.windows...)
	points = append(points, labAt{s.end.at, s.end.host})
	out := make([]float64, 0, len(points)-1)
	for i := 1; i < len(points); i++ {
		a, okA := points[i-1].host.Groups[s.ids["lab"]]
		b, okB := points[i].host.Groups[s.ids["lab"]]
		sent := sentBetween(res.Seconds, points[i-1].at.Sub(start), points[i].at.Sub(start))
		if !okA || !okB || b.CPU < a.CPU || sent <= 0 {
			return nil, false
		}
		out = append(out, float64(b.CPU-a.CPU)/float64(time.Microsecond)/sent)
	}
	return out, true
}

// sentBetween are the requests sent between two moments of the run; a second
// that is cut by one of them gives its part.
func sentBetween(seconds []exchange.Second, from, to time.Duration) float64 {
	sum := 0.0
	for _, second := range seconds {
		begin := time.Duration(second.Second) * time.Second
		if part := min(to, begin+time.Second) - max(from, begin); part > 0 {
			sum += float64(second.Sent) * part.Seconds()
		}
	}
	return sum
}

// spoiledWindow is the worst window and the median of all, and whether the worst
// is above the median by more than the limit. Fewer than record.MinLabWindows
// windows are not judged.
func spoiledWindow(windows []float64) (worst int, median float64, spoiled bool) {
	if len(windows) < record.MinLabWindows {
		return 0, 0, false
	}
	sorted := slices.Sorted(slices.Values(windows))
	median = (sorted[(len(sorted)-1)/2] + sorted[len(sorted)/2]) / 2
	for i, v := range windows {
		if v > windows[worst] {
			worst = i
		}
	}
	// The difference is divided by the median: exactly the limit passes.
	return worst, median, median > 0 && (windows[worst]-median)/median > record.MaxLabWindowExcess
}

// cpuSeconds is the processor time of a service between two readings of its
// cgroup, found by key. It is nil if one of them is missing, the counter went
// back or the container is not the one it was: that is no zero.
func (s *session) cpuSeconds(service, key string, from, to map[string]host.Cgroup) *float64 {
	a, okA := from[key]
	b, okB := to[key]
	if !okA || !okB || b.CPU < a.CPU || slices.Contains(s.restarts, service) {
		return nil
	}
	v := (b.CPU - a.CPU).Seconds()
	return &v
}

// swapPagesOfTheRule are the swapped pages that can make a run invalid: those of
// the containers of bidder and lab (decision 011, 8). The pages of the whole
// machine are in the record and spoil nothing: other programs swap too.
func swapPagesOfTheRule(env record.Env) uint64 {
	return env.ContainerSwapPages["bidder"] + env.ContainerSwapPages["lab"]
}

// swapSpoils (decision 011, 10): the kernel swaps out a few idle pages also with
// free memory. A page delays about one request, so fewer pages than a thousandth
// of the requests do not move p99.
func swapSpoils(pages, sent uint64) bool { return pages > sent/requestsPerSwapPage }

// apart reports whether the two sets have no physical core in common.
func apart(a, b []int, siblings map[int][]int) bool {
	for _, core := range a {
		if slices.ContainsFunc(append(slices.Clone(siblings[core]), core), func(s int) bool { return slices.Contains(b, s) }) {
			return false
		}
	}
	return true
}

// busiest is the largest share of the cores of lab over any busyWindow of the
// measurement, or over all of it if it is shorter.
func (s *session) busiest(from, to *reading) *float64 {
	points := []idleAt{{from.at, s.labIdle(from.host)}}
	points = append(points, s.lab...)
	var out *float64
	i := 0
	for j := range points {
		for i+1 < j && points[j].at.Sub(points[i+1].at) >= busyWindow {
			i++
		}
		if over := points[j].at.Sub(points[i].at); over >= busyWindow {
			if v := s.labShare(points[j].idle-points[i].idle, over); v != nil && (out == nil || *v > *out) {
				out = v
			}
		}
	}
	if out == nil {
		last := points[len(points)-1]
		out = s.labShare(last.idle-points[0].idle, last.at.Sub(points[0].at))
	}
	return out
}

// judgeBidder takes the processor time for a request (TZ 6.1) and checks that
// the bidder has counted what was sent.
func (s *session) judgeBidder() {
	rec := s.rec
	if rec.Exchange == nil || s.begin == nil || s.end == nil || !s.begin.ok || !s.end.ok {
		if rec.Exchange != nil {
			s.fail("процессор на запрос не измерен")
		}
		return
	}
	a, b := s.begin.metrics, s.end.metrics
	requests, cpu := b.requests-a.requests, b.cpu-a.cpu
	if requests <= 0 || cpu < 0 {
		s.fail("счётчики бидера не выросли или пошли назад: бидер перезапускался или не получал запросов")
		return
	}
	perRequest := cpu / requests * 1e6
	rec.Bidder = record.Bidder{Requests: uint64(requests), CPUSeconds: cpu, CPUUsPerRequest: &perRequest, Nobid: map[string]uint64{}}
	for reason, v := range b.nobid {
		if d := v - a.nobid[reason]; d > 0 {
			rec.Bidder.Nobid[reason] = uint64(d)
		}
	}
	if from, ok := a.shed(); ok {
		if to, ok := b.shed(); ok && to >= from {
			share := (to - from) / requests
			rec.Bidder.ShedShare = &share
		}
	}
	total := rec.Exchange.Total
	sent := float64(total.Sent)
	// A request without an answer may or may not have reached the bidder.
	if requests < sent-float64(total.Errors)-requestSlack*sent || requests > sent*(1+requestSlack) {
		s.fail("бидер насчитал %.0f запросов, а отправлено %d", requests, total.Sent)
	}
}

// judgeRamp finds the knee: the last step where the limits of the scenario held
// and at most record.MaxShedShare of the requests were shed, all steps before it too.
func (s *session) judgeRamp(bad func(string, ...any)) {
	rec := s.rec
	res := rec.Exchange
	if res == nil || res.Ramp == nil {
		return
	}
	ramp := &record.Ramp{}
	index := 0
	for _, seg := range res.Segs {
		if seg.Name != "step" {
			continue
		}
		step := record.Step{RPS: seg.RPS, Verdict: seg.Verdict}
		if index < len(s.steps) {
			step.ShedShare, step.LabBusy = s.steps[index].shed, s.steps[index].lab
		}
		index++
		ramp.Steps = append(ramp.Steps, step)
	}
	for _, step := range ramp.Steps {
		by := stepEnd(step)
		if by == "" {
			ramp.LastOKRPS = step.RPS
			continue
		}
		if by != unjudged {
			ramp.StoppedBy, ramp.StoppedRPS = by, step.RPS
		}
		break
	}
	ramp.LastOKValid = ramp.LastOKRPS > 0 && res.Ramp.LastOKValid
	rec.Ramp = ramp
}

// unjudged is a step that was cut short.
const unjudged = "unjudged"

// stepEnd says who ends the ramp at this step, "" if it passed. A busy lab
// never lets the bidder be blamed.
func stepEnd(step record.Step) string {
	busy := step.LabBusy != nil && *step.LabBusy > maxLabBusy
	shed := step.ShedShare != nil && *step.ShedShare > record.MaxShedShare
	switch {
	case shed && !busy, step.Verdict == exchange.VerdictBidder && !busy:
		return exchange.VerdictBidder
	case shed, step.Verdict == exchange.VerdictBidder, step.Verdict == exchange.VerdictUnclear:
		return exchange.VerdictUnclear
	case step.Verdict == exchange.VerdictGenerator, busy:
		return exchange.VerdictGenerator
	case step.Verdict == "":
		return unjudged
	case step.ShedShare == nil:
		return exchange.VerdictUnclear
	}
	return ""
}

// judgeEdits: edits that did not keep their schedule spoil the measurement,
// failed ones the run.
func (s *session) judgeEdits(bad func(string, ...any)) {
	c := s.rec.Control
	// Without a whole load there is nothing to judge: the run is invalid anyway.
	if s.plan.settings.Scenario.Control == nil || s.plan.settings.Scenario.Control.EditsPerS <= 0 || s.rec.Exchange == nil {
		return
	}
	if c == nil || c.Edits == nil || c.Edits.Scheduled == 0 {
		s.fail("правки по сценарию не отправлялись")
		return
	}
	e := c.Edits
	if e.Failed*100 > e.Scheduled {
		s.fail("ошибки у %d правок из %d, больше 1 %% (первая: %s)", e.Failed, e.Scheduled, e.Error)
	}
	if e.Lagged*100 > e.Scheduled {
		bad("правки отставали от расписания: %d из %d позже на %v и больше, больше 1 %%", e.Lagged, e.Scheduled, editLag)
	}
}
