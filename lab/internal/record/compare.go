package record

import (
	"fmt"
	"maps"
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
	// Warnings are differences that make the figures unfair to compare.
	Warnings []string
	// Invalid is why the comparison as a whole concludes nothing, "" if it may.
	Invalid string
	// Reference is the spread of lab over the runs of a changing load: it is
	// printed and judges nothing.
	Reference string
	// Unchecked is what could not be looked at for interference.
	Unchecked []string
	Used      []string // "base/variant"
	Dropped   []string // and why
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

func isShare(f figure) bool {
	return slices.ContainsFunc(shares, func(s figure) bool { return s.name == f.name })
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

// maxShareGap is the difference of the medians of a share, base against
// variant, above which they are told apart: one point of a hundred. It is no
// threshold of acceptance, only the line of a warning.
const maxShareGap = 0.01

// shares are what the bidder did with the requests: a variant that sheds or
// refuses more spends less and answers sooner without being faster.
var shares = []figure{
	{"доля shed, %", false, func(r *Record) (float64, bool) {
		if r.Bidder.ShedShare == nil {
			return 0, false
		}
		return 100 * *r.Bidder.ShedShare, true
	}},
	{"доля ставок, %", false, func(r *Record) (float64, bool) {
		if !requests(r) {
			return 0, false
		}
		return 100 * float64(bids(r)) / float64(r.Exchange.Total.Sent), true
	}},
}

// alike refuses runs of one side that did not run the same: their differences
// would be taken for noise.
func alike(side string, runs []*Record) error {
	for _, r := range runs[min(1, len(runs)):] {
		first := runs[0]
		if r.SettingsHash != first.SettingsHash {
			return fmt.Errorf("compare: у прогонов %s разные настройки: хеш %s у %s и %s у %s",
				side, first.SettingsHash, first.RunID, r.SettingsHash, r.RunID)
		}
		names := slices.Concat(slices.Collect(maps.Keys(first.Images)), slices.Collect(maps.Keys(r.Images)))
		slices.Sort(names)
		for _, name := range slices.Compact(names) {
			// By the id alone: a tag that moved during lab ab leaves the run the
			// same image under another reference.
			if r.Images[name].ID != first.Images[name].ID {
				return fmt.Errorf("compare: у прогонов %s разные образы %s: %q у %s и %q у %s",
					side, name, first.Images[name].Ref+" "+first.Images[name].ID, first.RunID,
					r.Images[name].Ref+" "+r.Images[name].ID, r.RunID)
			}
		}
	}
	return nil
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
	for i, side := range []string{"базы", "варианта"} {
		var used []*Record
		for _, p := range pairs {
			used = append(used, p[i])
		}
		if err := alike(side, used); err != nil {
			return out, err
		}
	}
	out.interference(pairs)
	for _, f := range slices.Concat(figures, shares) {
		var bases, variants, d []float64
		for _, p := range pairs {
			b, okB := f.of(p[0])
			v, okV := f.of(p[1])
			// A share may be zero; a figure with an interval may not.
			if okB && okV && (!f.main && isShare(f) || b > 0 && v > 0) {
				bases, variants = append(bases, b), append(variants, v)
				if f.main {
					d = append(d, math.Log(v)-math.Log(b))
				}
			}
		}
		m := Metric{Name: f.name, Main: f.main, Pairs: len(bases), Verdict: None}
		if len(bases) > 0 {
			m.BaseMedian, m.VarMedian = median(bases), median(variants)
			if m.BaseMedian > 0 {
				m.Change = m.VarMedian/m.BaseMedian - 1
			}
			if isShare(f) && math.Abs(m.VarMedian-m.BaseMedian) > 100*maxShareGap {
				out.Warnings = append(out.Warnings, fmt.Sprintf(
					"%s расходится: %.2f у базы и %.2f у варианта. Бидер делает разную работу, скорость сравнивать нечестно",
					m.Name, m.BaseMedian, m.VarMedian))
			}
		}
		if f.main && len(d) >= minPairs && out.Invalid == "" {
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

// interference looks at the processor time of lab for a request over all runs
// that take part: under a constant load lab does the same work in each run, so a
// machine that gave other programs more in one of them shows here. A variant may
// change that work too, by the share of bids, of shed or the connections: the
// figures cannot tell the two apart, and neither is compared. Under a changing
// load that time depends on the load and on the knee too.
func (c *Compared) interference(pairs [][2]*Record) {
	var constant, changing spread
	var noWindows, noCPU []string
	for _, p := range pairs {
		for _, r := range p {
			of := &changing
			if r.Shape == "const" {
				of = &constant
				// A run of a changing load has no windows by the rule itself.
				if len(r.Env.LabWindowsUs) < MinLabWindows {
					noWindows = append(noWindows, r.RunID)
				}
			}
			v := labUsPerRequest(r)
			if v == nil || *v <= 0 {
				noCPU = append(noCPU, r.RunID)
				continue
			}
			of.add(r.RunID, *v)
		}
	}
	if len(noWindows) > 0 {
		c.Unchecked = append(c.Unchecked, fmt.Sprintf("внутри прогонов %s: в записи нет процессора `lab` хотя бы по %d окнам",
			strings.Join(noWindows, ", "), MinLabWindows))
	}
	if len(noCPU) > 0 {
		c.Unchecked = append(c.Unchecked, fmt.Sprintf("между прогонами %s и остальными: процессор `lab` на запрос не измерен",
			strings.Join(noCPU, ", ")))
	}
	// The difference is divided by the smallest: exactly the limit passes.
	if constant.share() > MaxLabSpread {
		c.Invalid = fmt.Sprintf("процессор `lab` на запрос различается на %.1f %% при пределе %g %%: %s; сравнивать нельзя: "+
			"машине мешали или вариант сам меняет работу `lab`; по прогонам, мкс: %s", 100*constant.share(), 100*MaxLabSpread, constant.ends(), strings.Join(constant.all, "; "))
	}
	if len(changing.all) > 0 {
		c.Reference = fmt.Sprintf("процессор `lab` на запрос при меняющейся нагрузке различается на %.1f %%: %s; "+
			"по прогонам, мкс: %s", 100*changing.share(), changing.ends(), strings.Join(changing.all, "; "))
	}
}

// spread is the smallest and the largest processor time of lab for a request.
type spread struct {
	all               []string // "run: time"
	least, most       float64
	leastRun, mostRun string
}

func (s *spread) add(run string, v float64) {
	if len(s.all) == 0 || v < s.least {
		s.least, s.leastRun = v, run
	}
	if len(s.all) == 0 || v > s.most {
		s.most, s.mostRun = v, run
	}
	s.all = append(s.all, fmt.Sprintf("%s: %.1f", run, v))
}

// share is how far the largest is above the smallest; 0 without runs.
func (s *spread) share() float64 {
	if len(s.all) == 0 {
		return 0
	}
	return (s.most - s.least) / s.least
}

func (s *spread) ends() string {
	return fmt.Sprintf("от %.1f мкс (прогон %s) до %.1f мкс (прогон %s)", s.least, s.leastRun, s.most, s.mostRun)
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
	for _, w := range c.Warnings {
		line("**Предупреждение:** %s", w)
	}
	if c.Invalid != "" {
		line("**Сравнение недействительно:** %s", c.Invalid)
	}
	if c.Reference != "" {
		line("Справочно: %s", c.Reference)
	}
	for _, u := range c.Unchecked {
		line("Проверить помехи нельзя %s", u)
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
