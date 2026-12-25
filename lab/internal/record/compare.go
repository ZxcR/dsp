package record

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Verdicts of a comparison.
const (
	Better = "лучше"
	Worse  = "хуже"
	Same   = "не видно разницы"
	// None: fewer than minPairs pairs, or a reference figure.
	None = "вывода нет"
)

// minPairs is the fewest pairs a conclusion is made of.
const minPairs = 3

// tQuantiles are the values of Student's t with 1 to 30 degrees of freedom
// that are exceeded with probability 0.0125: the two-sided level 0.05 shared by
// the two main figures (Bonferroni). Above 30 the last one is used, which only
// widens the interval.
var tQuantiles = [...]float64{
	25.452, 6.205, 4.177, 3.495, 3.163, 2.969, 2.841, 2.752, 2.685, 2.634,
	2.593, 2.560, 2.533, 2.510, 2.490, 2.473, 2.458, 2.445, 2.433, 2.423,
	2.414, 2.405, 2.398, 2.391, 2.385, 2.379, 2.373, 2.368, 2.364, 2.360,
}

// Metric is one figure of a comparison. Lower is better for all of them.
type Metric struct {
	Name       string
	Main       bool
	Pairs      int
	BaseMedian float64
	VarMedian  float64
	// Change is exp(mean of d) - 1 and Low, High its interval, where d is
	// ln(variant) - ln(base) of one pair. Only a main figure has an interval.
	Change, Low, High float64
	Verdict           string
}

// Compared are pairs of runs.
type Compared struct {
	Metrics []Metric
	Used    []string // "base/variant"
	Dropped []string // and why
}

type figure struct {
	name string
	main bool
	of   func(r *Record) (float64, bool)
}

// The main figures are those of decision 011, interpretation 6.
var figures = []figure{
	{"процессор на запрос, мкс", true, func(r *Record) (float64, bool) {
		if r.Bidder.CPUUsPerRequest == nil {
			return 0, false
		}
		return *r.Bidder.CPUUsPerRequest, true
	}},
	{"p99, мкс", true, percentileOf(func(r *Record) int64 { return r.Exchange.Total.P99Us })},
	{"p50, мкс", false, percentileOf(func(r *Record) int64 { return r.Exchange.Total.P50Us })},
	{"p99.9, мкс", false, percentileOf(func(r *Record) int64 { return r.Exchange.Total.P999Us })},
	{"память bidder, байт", false, func(r *Record) (float64, bool) {
		s, ok := r.Env.Services["bidder"]
		return float64(s.MemoryBytes), ok
	}},
}

func percentileOf(of func(*Record) int64) func(*Record) (float64, bool) {
	return func(r *Record) (float64, bool) {
		if r.Exchange == nil {
			return 0, false
		}
		v := of(r)
		return float64(v), v > 0
	}
}

// unfit says why a run takes no part, "" if it does.
func unfit(r *Record) string {
	switch {
	case r.Unmeasured:
		return "замер не засчитан"
	case len(r.Invalid) > 0:
		return "недействителен"
	case !Verify(r, "").Passed():
		return "сверка не пройдена"
	}
	return ""
}

// Compare compares the runs by pairs, base[i] with variant[i].
//
// For a main figure: d_i = ln(v_i) - ln(b_i), m the mean of d, s its standard
// deviation with n-1, and the interval m ± t(n-1) * s / sqrt(n), where t is of
// the level 0.05 / 2. It holds both main figures at once with 95 %. An interval
// below zero is better, above it worse, else there is no difference to be seen.
// Fewer than 3 pairs give no conclusion.
func Compare(base, variant []*Record) (Compared, error) {
	var out Compared
	if len(base) != len(variant) || len(base) == 0 {
		return out, fmt.Errorf("compare: %d runs of the base and %d of the variant: want pairs", len(base), len(variant))
	}
	seen := map[string]bool{}
	for _, r := range slices.Concat(base, variant) {
		if seen[r.RunID] {
			return out, fmt.Errorf("compare: run %s is named twice", r.RunID)
		}
		seen[r.RunID] = true
	}
	var pairs [][2]*Record
	for i, b := range base {
		v := variant[i]
		name := b.RunID + "/" + v.RunID
		var why []string
		for _, r := range []*Record{b, v} {
			if reason := unfit(r); reason != "" {
				why = append(why, "прогон "+r.RunID+": "+reason)
			}
		}
		if b.Scenario != v.Scenario || b.Seed != v.Seed || b.RPS != v.RPS {
			why = append(why, "в паре разные сценарий, зерно или нагрузка")
		}
		if len(why) > 0 {
			out.Dropped = append(out.Dropped, name+": "+strings.Join(why, ", "))
			continue
		}
		out.Used = append(out.Used, name)
		pairs = append(pairs, [2]*Record{b, v})
	}
	for _, f := range figures {
		var bases, variants, d []float64
		for _, p := range pairs {
			b, okB := f.of(p[0])
			v, okV := f.of(p[1])
			if okB && okV && b > 0 && v > 0 {
				bases, variants = append(bases, b), append(variants, v)
				d = append(d, math.Log(v)-math.Log(b))
			}
		}
		m := Metric{Name: f.name, Main: f.main, Pairs: len(d), Verdict: None}
		if len(d) > 0 {
			m.BaseMedian, m.VarMedian = median(bases), median(variants)
			m.Change = m.VarMedian/m.BaseMedian - 1
		}
		if f.main && len(d) >= minPairs {
			mean, half := interval(d)
			m.Change, m.Low, m.High = math.Expm1(mean), math.Expm1(mean-half), math.Expm1(mean+half)
			switch {
			case mean+half < 0:
				m.Verdict = Better
			case mean-half > 0:
				m.Verdict = Worse
			default:
				m.Verdict = Same
			}
		}
		out.Metrics = append(out.Metrics, m)
	}
	return out, nil
}

// Concluded: every main figure has a verdict.
func (c Compared) Concluded() bool {
	for _, m := range c.Metrics {
		if m.Main && m.Verdict == None {
			return false
		}
	}
	return len(c.Metrics) > 0
}

// interval is the mean and the half width of the interval of Compare.
func interval(d []float64) (mean, half float64) {
	n := float64(len(d))
	for _, x := range d {
		mean += x
	}
	mean /= n
	ss := 0.0
	for _, x := range d {
		ss += (x - mean) * (x - mean)
	}
	t := tQuantiles[min(len(d)-1, len(tQuantiles))-1]
	return mean, t * math.Sqrt(ss/(n-1)/n)
}

func median(values []float64) float64 {
	s := slices.Sorted(slices.Values(values))
	return (s[(len(s)-1)/2] + s[len(s)/2]) / 2
}

// Markdown is the table of a comparison.
func (c Compared) Markdown() string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	line("Пары (база/вариант): %s", cmpOr(strings.Join(c.Used, ", "), "нет"))
	for _, d := range c.Dropped {
		line("Не участвует %s", d)
	}
	line("")
	line("| Показатель | Пар | Медиана базы | Медиана варианта | Разница | Интервал | Вывод |")
	line("| --- | ---: | ---: | ---: | ---: | --- | --- |")
	for _, m := range c.Metrics {
		span, verdict := "-", m.Verdict
		if m.Main && m.Verdict != None {
			span = fmt.Sprintf("от %+.2f %% до %+.2f %%", 100*m.Low, 100*m.High)
		}
		if !m.Main {
			verdict = "справочно"
		}
		if m.Pairs == 0 {
			line("| %s | 0 | - | - | - | - | %s |", m.Name, verdict)
			continue
		}
		line("| %s | %d | %.1f | %.1f | %+.2f %% | %s | %s |",
			m.Name, m.Pairs, m.BaseMedian, m.VarMedian, 100*m.Change, span, verdict)
	}
	return b.String()
}
