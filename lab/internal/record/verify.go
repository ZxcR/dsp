package record

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"dsp-lab/lab/internal/exchange"
)

// Statuses of a check.
const (
	OK          = "ok"
	Failed      = "failed"
	Skipped     = "skipped"
	NotEnforced = "not_enforced" // of an unmeasured run: printed, does not fail
)

// Checks that every run has beside those of its scenario.
const (
	CheckMeasurement = "measurement" // the validity of TZ 7.1 and decision 011
	CheckLogs        = "logs"        // TZ 4, I9
	checkLatency     = "latency"
	checkValid       = "valid"
)

// laterStages are the checks of TZ 7.6 that this stage does not do.
var laterStages = map[string]int{
	"pause": 2, "events": 3, "budget": 4, "over": 4, "pacing": 4, "frequency": 5, "model": 6, "billing": 7,
}

// Check of one kind.
type Check struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

// Checks are the results of verify.
type Checks []Check

// Passed: nothing failed and something was checked.
func (c Checks) Passed() bool {
	done := false
	for _, one := range c {
		switch one.Status {
		case Failed:
			return false
		case OK, NotEnforced:
			done = true
		}
	}
	return done
}

// Verify checks the run. only names one check; "" means all of the scenario,
// with the measurement and the logs.
func Verify(r *Record, only string) Checks {
	names := []string{only}
	// One check of a run that is no measurement is no success either.
	if only != "" && only != CheckMeasurement && len(r.Invalid) > 0 {
		names = []string{CheckMeasurement, only}
	}
	if only == "" {
		names = []string{CheckMeasurement}
		names = append(names, r.Verify...)
		// The limits of spike are of its latency, which its list does not name.
		if r.Shape == "spike" && !slices.Contains(names, checkLatency) {
			names = append(names, checkLatency)
		}
		names = append(names, CheckLogs)
	}
	var out Checks
	for _, name := range names {
		c := Check{Name: name}
		switch name {
		case CheckMeasurement:
			c.Status, c.Detail = measurement(r)
		case checkLatency:
			c.Status, c.Detail = latency(r)
		case checkValid:
			c.Status, c.Detail = valid(r)
		case CheckLogs:
			c.Status, c.Detail = logs(r)
		default:
			c.Status, c.Detail = Skipped, "неизвестная проверка"
			if stage, ok := laterStages[name]; ok {
				c.Detail = fmt.Sprintf("пропущена: проверка этапа %d", stage)
			} else {
				c.Status = Failed
			}
		}
		out = append(out, c)
	}
	return out
}

func requests(r *Record) bool { return r.Exchange != nil && r.Exchange.Total.Sent > 0 }

// bids are the requests of the measurement answered with a bid in time.
func bids(r *Record) uint64 { return r.Exchange.Total.Won + r.Exchange.Total.Lost }

// empty says why the measurement measured nothing, "" if it did. A bidder that
// only sheds or answers 204 is fast and does no work.
func empty(r *Record) string {
	switch {
	case !requests(r):
		return "ни одного запроса в замере"
	case bids(r) == 0:
		return "ни одной ставки в замере"
	}
	return ""
}

func measurement(r *Record) (string, string) {
	reasons := r.Invalid
	if text := empty(r); text != "" {
		reasons = append(slices.Clone(reasons), text)
	}
	switch {
	case len(reasons) > 0:
		return Failed, "прогон недействителен: " + strings.Join(reasons, "; ")
	case r.Unmeasured:
		return NotEnforced, "замер не засчитан: " + strings.Join(r.NotEnforced, "; ")
	}
	return OK, "замер действителен"
}

func valid(r *Record) (string, string) {
	if text := empty(r); text != "" {
		return Failed, text
	}
	total, warmup := r.Exchange.Total.Invalid, r.Exchange.Warmup.Invalid
	detail := fmt.Sprintf("ответов invalid: %d в замере, %d в прогреве", total, warmup)
	if total+warmup > 0 {
		return Failed, detail
	}
	return OK, detail
}

func logs(r *Record) (string, string) {
	if len(r.Leaks) > 0 {
		var found []string
		for _, l := range r.Leaks {
			found = append(found, fmt.Sprintf("%s: %s, %d", l.Service, l.Kind, l.Count))
		}
		return Failed, "в логах есть запрещённое (значения не пишутся): " + strings.Join(found, "; ")
	}
	if !r.LogsSearched {
		return Failed, "логи не просмотрены"
	}
	if r.Format == 0 {
		return OK, "номеров пользователей и токенов в логах нет; IP и User-Agent в этом прогоне не искались"
	}
	return OK, "номеров пользователей, токенов, IP пользователя и полного User-Agent в логах нет"
}

// latency is the share of timeouts and p99 within the limits of the scenario,
// and for spike the late answers of the spike and the time back to normal.
func latency(r *Record) (string, string) {
	l := r.Limits
	spike := r.Shape == "spike" && (l.LateAnswerShareMax != nil || l.RecoverSMax != nil)
	if l.TimeoutShareMax == nil && l.P99MsMax == nil && l.ShedShareMax == nil && !spike {
		return Skipped, "пропущена: у сценария нет пределов задержки"
	}
	if text := empty(r); text != "" {
		return Failed, text
	}
	var parts []string
	failed := false
	add := func(ok bool, format string, args ...any) {
		text := fmt.Sprintf(format, args...)
		if !ok {
			failed = true
			text += " (нарушение)"
		}
		parts = append(parts, text)
	}
	total := r.Exchange.Total
	if limit := l.TimeoutShareMax; limit != nil {
		add(float64(total.Late) <= *limit*float64(total.Sent), "тайм-аутов %d из %d при пределе %s", total.Late, total.Sent, percent(*limit))
	}
	if limit := l.P99MsMax; limit != nil {
		add(total.P99Us >= 0 && float64(total.P99Us) <= *limit*1000, "p99 %s при пределе %g мс", milliseconds(total.P99Us), *limit)
	}
	if limit := l.ShedShareMax; limit != nil {
		v := r.Bidder.ShedShare
		add(v != nil && *v <= *limit, "доля shed %s при пределе %s", optional(v), percent(*limit))
	}
	if spike {
		s, ok := Spike(r.Exchange)
		if !ok {
			add(false, "в прогоне нет участков всплеска")
		} else {
			if limit := l.LateAnswerShareMax; limit != nil {
				add(float64(s.Late) <= *limit*float64(s.Sent), "поздних ответов во всплеске %d из %d при пределе %s",
					s.Late, s.Sent, percent(*limit))
			}
			if limit := l.RecoverSMax; limit != nil {
				if s.RecoverS == nil {
					add(false, "возврата к норме нет до конца прогона")
				} else {
					add(*s.RecoverS <= *limit, "возврат к норме за %.0f с при пределе %g с", *s.RecoverS, *limit)
				}
			}
		}
	}
	detail := strings.Join(parts, "; ")
	switch {
	case r.Unmeasured:
		return NotEnforced, "только печатается: " + detail
	case failed:
		return Failed, detail
	}
	return OK, detail
}

// SpikeResult is what the limits of spike are about.
type SpikeResult struct {
	Late, Sent uint64   // of the requests of the spike
	RecoverS   *float64 // from the end of the spike; nil if it never came back
}

// normalSeconds in a row make a return to normal: one quiet second in the
// middle of an overload is not one.
const normalSeconds = 5

// Spike judges a run of load.shape spike.
//
// A second after the spike is normal if nothing was left unsent, at most 1 % of
// its requests were late, its p99 is at most twice the p99 before the spike (or
// 10 ms above it, if that is more) and its share of 204 is at most 5 points
// above the share before: a bidder that still sheds answers fast. The time to
// normal ends where normalSeconds normal seconds in a row begin.
func Spike(res *exchange.Result) (SpikeResult, bool) {
	var before, spike *exchange.Segment
	for i := range res.Segs {
		switch res.Segs[i].Name {
		case "before":
			before = &res.Segs[i]
		case "spike":
			spike = &res.Segs[i]
		}
	}
	if before == nil || spike == nil || before.Sent == 0 || spike.Sent == 0 {
		return SpikeResult{}, false
	}
	out := SpikeResult{Late: spike.Late, Sent: spike.Sent}
	p99 := max(2*before.P99Us, before.P99Us+10_000)
	nobid := float64(before.Nobid)/float64(before.Sent) + 0.05
	row := 0
	for _, s := range res.Seconds {
		if float64(s.Second) < math.Ceil(spike.EndS) {
			continue
		}
		normal := s.Sent > 0 && s.Unsent == 0 && s.Late*100 <= s.Sent && before.P99Us >= 0 && s.P99Us >= 0 && s.P99Us <= p99 &&
			float64(s.Nobid) <= nobid*float64(s.Sent)
		if !normal {
			row = 0
			continue
		}
		if row++; row == normalSeconds {
			took := max(float64(s.Second-normalSeconds+1)-spike.EndS, 0)
			out.RecoverS = &took
			break
		}
	}
	return out, true
}

func percent(share float64) string { return fmt.Sprintf("%g %%", math.Round(share*1e6)/1e4) }

func milliseconds(us int64) string {
	if us < 0 {
		return "выше всех ответов"
	}
	return fmt.Sprintf("%.2f мс", float64(us)/1000)
}
