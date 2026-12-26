package record

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Names of the files of a report.
const (
	ResultFile = "result.json"
	ReportFile = "report.md"
)

// Result is result.json: the fields of TZ 7.5 on top of the whole record.
type Result struct {
	Passed bool `json:"passed"`
	// Responses are the shares of the measurement by kind, of the sent ones.
	Responses map[string]float64 `json:"responses,omitempty"`
	LatencyUs map[string]int64   `json:"latency_us,omitempty"`
	// SpendMicros is what the market charged in the measurement, from
	// truth.auctions; nil if the table could not be read.
	SpendMicros *int64 `json:"spend_micros,omitempty"`
	Checks      Checks `json:"checks"`
	*Record
}

// NewResult verifies the run and sums it up.
func NewResult(r *Record) *Result {
	out := &Result{Record: r, Checks: Verify(r, "")}
	out.Passed = out.Checks.Passed()
	if r.Truth != nil {
		out.SpendMicros = &r.Truth.SpendMicros
	}
	if requests(r) {
		t := r.Exchange.Total
		share := func(n uint64) float64 { return float64(n) / float64(t.Sent) }
		out.Responses = map[string]float64{
			"won": share(t.Won), "lost": share(t.Lost), "nobid": share(t.Nobid), "invalid": share(t.Invalid),
			"timeout": share(t.Timeout), "late": share(t.Late), "errors": share(t.Errors), "bid": share(bids(r)),
		}
		out.LatencyUs = map[string]int64{"p50": t.P50Us, "p90": t.P90Us, "p99": t.P99Us, "p999": t.P999Us, "max": t.MaxUs}
	}
	return out
}

// Report writes result.json and report.md into the folder of the run.
func Report(runs string, r *Record) (*Result, error) {
	res := NewResult(r)
	dir := filepath.Join(runs, r.RunID)
	if err := writeJSON(filepath.Join(dir, ResultFile), res); err != nil {
		return nil, fmt.Errorf("write %s: %w", ResultFile, err)
	}
	if err := os.WriteFile(filepath.Join(dir, ReportFile), []byte(Markdown(res)), 0o644); err != nil {
		return nil, fmt.Errorf("write %s: %w", ReportFile, err)
	}
	return res, nil
}

// Rubles writes micro-units without fractions of a float.
func Rubles(micros int64) string {
	sign, u := "", uint64(micros)
	if micros < 0 {
		sign, u = "-", -u
	}
	return fmt.Sprintf("%s%d.%06d ₽", sign, u/1_000_000, u%1_000_000)
}

var statusNames = map[string]string{
	OK: "пройдена", Failed: "НЕ ПРОЙДЕНА", Skipped: "пропущена", NotEnforced: "не засчитывается",
}

// Markdown is report.md.
func Markdown(res *Result) string {
	r := res.Record
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	verdict := "ПРОЙДЕН"
	switch {
	case len(r.Invalid) > 0:
		verdict = "НЕДЕЙСТВИТЕЛЕН"
	case !res.Passed:
		verdict = "ПРОВАЛЕН"
	case r.Unmeasured:
		verdict = "ответы проверены, замер не засчитан"
	}
	line("# Прогон %s: %s", r.RunID, r.Scenario)
	line("")
	line("**Итог: %s.**", verdict)
	line("")
	if len(r.Invalid) > 0 {
		line("## Почему прогон недействителен")
		line("")
		for _, reason := range r.Invalid {
			line("- %s", reason)
		}
		line("")
	}
	line("## Проверки")
	line("")
	line("| Проверка | Итог | Подробности |")
	line("| --- | --- | --- |")
	for _, c := range res.Checks {
		line("| `%s` | %s | %s |", c.Name, statusNames[c.Status], strings.ReplaceAll(c.Detail, "|", "\\|"))
	}
	line("")
	for _, s := range r.Skipped {
		line("- Пропущено: %s", s)
	}
	if r.Exchange != nil {
		for _, f := range r.Exchange.SkippedFaults {
			line("- Пропущено: сбой `%s` (этап 3)", f)
		}
	}
	line("")
	line("## Условия")
	line("")
	line("| | |")
	line("| --- | --- |")
	line("| Нагрузка | %s, %d запр/с |", r.Shape, r.RPS)
	line("| Зерно | %d |", r.Seed)
	line("| Замены | %s |", list(r.Sets))
	line("| Вариант | %s |", list(r.Variant))
	line("| Хеш настроек | `%s` |", r.SettingsHash)
	line("| Процессор | %s |", r.CPUModel)
	for _, name := range slices.Sorted(maps.Keys(r.Images)) {
		line("| Образ `%s` | `%s` (`%s`) |", name, r.Images[name].Ref, r.Images[name].ID)
	}
	line("")
	if requests(r) {
		t := r.Exchange.Total
		line("## Замер")
		line("")
		line("| Показатель | Значение |")
		line("| --- | --- |")
		line("| Отправлено | %d |", t.Sent)
		for _, k := range []string{"bid", "won", "lost", "nobid", "invalid", "timeout", "late", "errors"} {
			line("| Доля %s | %s |", k, percent(res.Responses[k]))
		}
		line("| p50 / p90 | %s / %s |", milliseconds(t.P50Us), milliseconds(t.P90Us))
		line("| p99 / p99.9 | %s / %s |", milliseconds(t.P99Us), milliseconds(t.P999Us))
		line("| Максимум | %s |", milliseconds(t.MaxUs))
		line("| Отставание генератора | %s |", percent(t.LagShare))
		if v := r.Bidder.CPUUsPerRequest; v != nil {
			line("| Процессор бидера на запрос | %.1f мкс |", *v)
		} else {
			line("| Процессор бидера на запрос | не измерен |")
		}
		if v := labUsPerRequest(r); v != nil {
			line("| Процессор `lab` на запрос | %.1f мкс |", *v)
		} else {
			line("| Процессор `lab` на запрос | не измерен |")
		}
		if w := r.Env.LabWindowsUs; len(w) > 0 {
			line("| Процессор `lab` на запрос по окнам от %s, мкс | %s |", LabWindow, decimals(w))
		}
		for _, name := range others(r) {
			if v := r.Env.Services[name].CPUSeconds; v != nil {
				line("| Процессор `%s` за замер | %.2f с |", name, *v)
			} else {
				line("| Процессор `%s` за замер | не измерен |", name)
			}
		}
		line("| Доля отказов `shed` | %s |", optional(r.Bidder.ShedShare))
		for _, name := range slices.Sorted(maps.Keys(r.Env.Services)) {
			s := r.Env.Services[name]
			line("| Память `%s`, сейчас / пик | %d / %d МиБ |", name, s.MemoryBytes>>20, s.PeakBytes>>20)
		}
		if res.SpendMicros != nil {
			line("| Расход замера (без прогрева) | %s |", Rubles(*res.SpendMicros))
		} else {
			line("| Расход замера | таблица не прочитана |")
		}
		line("")
	}
	if r.Ramp != nil {
		line("## Ступени")
		line("")
		valid := "засчитана"
		if !r.Ramp.LastOKValid {
			valid = "не засчитана"
		}
		line("Последняя успешная ступень: %d запр/с (%s). Остановил: %s на %d запр/с.",
			r.Ramp.LastOKRPS, valid, cmpOr(r.Ramp.StoppedBy, "никто"), r.Ramp.StoppedRPS)
		line("")
		line("| запр/с | Вердикт биржи | Доля shed | Занятость ядер lab |")
		line("| ---: | --- | ---: | ---: |")
		for _, s := range r.Ramp.Steps {
			line("| %d | %s | %s | %s |", s.RPS, cmpOr(s.Verdict, "не вынесен"), optional(s.ShedShare), optional(s.LabBusy))
		}
		line("")
	}
	if c := r.Control; c != nil {
		line("## Правки и пауза")
		line("")
		line("| Показатель | Значение |")
		line("| --- | --- |")
		if e := c.Edits; e != nil {
			line("| Правок в секунду по сценарию | %d |", e.PerSecond)
			line("| Правок по расписанию / принято / ошибок | %d / %d / %d |", e.Scheduled, e.Done, e.Failed)
			share := 0.0
			if e.Scheduled > 0 {
				share = float64(e.Lagged) / float64(e.Scheduled)
			}
			line("| Отставание отправки правок: p50 / p99 / наибольшее | %s / %s / %s |",
				milliseconds(e.LagP50Us), milliseconds(e.LagP99Us), milliseconds(e.MaxLagUs))
			line("| Отправлены позже расписания больше чем на 5 мс | %d (%s) |", e.Lagged, percent(share))
			line("| Из них только из-за ожидания прошлого запроса по той же кампании; наибольшее ожидание | %d; %s |",
				e.LaggedByWait, milliseconds(e.MaxWaitUs))
			line("| Конфликтов версии (412) | %d |", e.Conflicts)
			line("| p99 ответа `control` на правку | %s |", milliseconds(e.P99Us))
			if e.Error != "" {
				line("| Первая ошибка правки | %s |", strings.ReplaceAll(e.Error, "|", "\\|"))
			}
		}
		if v := c.CPUSeconds; v != nil && c.WindowS > 0 {
			line("| Процессор всего `lab run` за %.0f с правок | %.2f с (%.2f ядра) |", c.WindowS, *v, *v/c.WindowS)
		} else {
			line("| Процессор `lab run` | не измерен |")
		}
		if p := c.Pause; p != nil {
			line("| Остановлено кампаний, из | %d из %d |", len(p.Campaigns), p.Asked)
		}
		line("")
	}
	line("## Машина")
	line("")
	line("| | |")
	line("| --- | --- |")
	line("| Страниц swap всей машины | %d |", r.Env.SwapPages)
	for _, name := range slices.Sorted(maps.Keys(r.Env.ContainerSwapPages)) {
		line("| Страниц swap контейнера `%s` | %d |", name, r.Env.ContainerSwapPages[name])
	}
	line("| Чужая нагрузка на ядрах bidder и lab | %s |", optional(r.Env.ForeignShare))
	line("| Занятость ядер lab, худшее окно | %s |", optional(r.Env.LabBusyShare))
	line("| Контрольный расчёт до / после | %.0f / %.0f |", r.Env.ControlBefore, r.Env.ControlAfter)
	line("| Расхождение расчёта | %s |", optional(r.Env.ControlDiff))
	line("| Тот же расчёт по медиане, справочно | %.0f / %.0f |", r.Env.ControlBeforeMedian, r.Env.ControlAfterMedian)
	if r.Trace != "" {
		line("| Трасса бидера | `%s` |", r.Trace)
	}
	for _, n := range r.Notes {
		line("")
		line("Замечание: %s", n)
	}
	return b.String()
}

// labUsPerRequest is the processor time of lab for a request that the bidder
// counted in the same span; nil if one of the two was not measured.
func labUsPerRequest(r *Record) *float64 {
	cpu := r.Env.Services["lab"].CPUSeconds
	if cpu == nil || r.Bidder.Requests == 0 {
		return nil
	}
	v := *cpu / float64(r.Bidder.Requests) * 1e6
	return &v
}

// others are the services of the run besides bidder and lab.
func others(r *Record) []string {
	names := slices.AppendSeq(slices.Collect(maps.Keys(r.Images)), maps.Keys(r.Env.Services))
	slices.Sort(names)
	return slices.DeleteFunc(slices.Compact(names), func(name string) bool { return name == "bidder" || name == "lab" })
}

func decimals(values []float64) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = fmt.Sprintf("%.1f", v)
	}
	return strings.Join(parts, ", ")
}

func optional(share *float64) string {
	if share == nil {
		return "не измерено"
	}
	return percent(*share)
}

func list(values []string) string {
	if len(values) == 0 {
		return "нет"
	}
	return "`" + strings.Join(values, "`, `") + "`"
}

func cmpOr(v, otherwise string) string {
	if v == "" {
		return otherwise
	}
	return v
}
