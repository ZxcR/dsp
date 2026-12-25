package record

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

// withLab is a good run whose lab has taken us microseconds for a request and
// whose windows were looked at.
func withLab(id int, us float64) *Record {
	r := measured(id, 100, 10_000)
	r.Bidder.Requests = 1_000_000
	// Seconds for a million requests are microseconds for one.
	r.Env.Services = map[string]Service{"lab": {CPUSeconds: &us}}
	r.Env.LabWindowsUs = []float64{us, us, us}
	return r
}

func sides(base, variant []float64) (b, v []*Record) {
	for i := range base {
		b = append(b, withLab(2*i+1, base[i]))
		v = append(v, withLab(2*i+2, variant[i]))
	}
	return b, v
}

func TestSpreadOfLabBetweenRuns(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		base, variant []float64
		invalid       bool
	}{
		"alike":            {base: []float64{100, 101, 100}, variant: []float64{100, 100, 101}},
		"exactly 10 %":     {base: []float64{200, 200, 200}, variant: []float64{220, 200, 200}},
		"above 10 %":       {base: []float64{200, 200, 200}, variant: []float64{220.2, 200, 200}, invalid: true},
		"inside one side":  {base: []float64{150, 170, 160}, variant: []float64{160, 160, 160}, invalid: true},
		"one pair, too":    {base: []float64{100}, variant: []float64{130}, invalid: true},
		"the variant side": {base: []float64{100, 100, 100}, variant: []float64{120, 120, 120}, invalid: true},
	} {
		got, err := Compare(sides(c.base, c.variant))
		if err != nil {
			t.Fatal(name, err)
		}
		if (got.Invalid != "") != c.invalid || len(got.Unchecked) != 0 {
			t.Error(name, got.Invalid, got.Unchecked)
		}
		text := got.Markdown()
		if strings.Contains(text, "Сравнение недействительно") != c.invalid {
			t.Error(name, text)
		}
		if !c.invalid {
			continue
		}
		for _, m := range got.Metrics {
			if m.Verdict != None {
				t.Error(name, m.Name, m.Verdict)
			}
		}
		if got.Concluded() || strings.Contains(text, Better) || strings.Contains(text, Worse) || strings.Contains(text, Same) {
			t.Error(name, text)
		}
	}
	got, err := Compare(sides([]float64{150, 170, 160}, []float64{160, 160, 160}))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"на 13.3 %", "сравнивать нельзя: машине мешали или вариант сам меняет работу `lab`", "от 150.0 мкс (прогон 1)", "до 170.0 мкс (прогон 3)", "2: 160.0"} {
		if !strings.Contains(got.Invalid, want) {
			t.Errorf("no %q in %s", want, got.Invalid)
		}
	}
}

// A run that takes no part disturbs no comparison.
func TestSpreadWithoutTheDroppedRuns(t *testing.T) {
	t.Parallel()
	base, variant := sides([]float64{100, 100, 100, 500}, []float64{100, 100, 100, 100})
	base[3].Invalid = []string{"прерван"}
	got, err := Compare(base, variant)
	if err != nil || got.Invalid != "" || !got.Concluded() {
		t.Error(err, got.Invalid)
	}
}

// Old records have no windows, and some runs no processor time of lab. What
// cannot be looked at is said; what can be is looked at all the same.
func TestInterferenceThatCannotBeChecked(t *testing.T) {
	t.Parallel()
	ids := func(n ...int) string {
		var out []string
		for _, v := range n {
			out = append(out, strconv.Itoa(v))
		}
		return strings.Join(out, ", ")
	}
	old := func() (b, v []*Record) {
		b, v = sides([]float64{100, 100, 100}, []float64{100, 100, 100})
		for _, r := range slices.Concat(b, v) {
			r.Env.LabWindowsUs = nil
		}
		return b, v
	}
	got, err := Compare(old())
	if err != nil || got.Invalid != "" || !got.Concluded() || len(got.Unchecked) != 1 ||
		!strings.Contains(got.Unchecked[0], "внутри прогонов "+ids(1, 2, 3, 4, 5, 6)+":") ||
		!strings.Contains(got.Markdown(), "Проверить помехи нельзя внутри прогонов") {
		t.Error(err, got.Invalid, got.Unchecked)
	}
	base, variant := old()
	base[1].Env.Services = nil
	variant[2].Env.LabWindowsUs = []float64{100, 100} // two windows say nothing
	got, err = Compare(base, variant)
	if err != nil || !got.Concluded() || len(got.Unchecked) != 2 ||
		!strings.Contains(got.Unchecked[0], "внутри прогонов "+ids(1, 2, 3, 4, 5, 6)+":") ||
		!strings.Contains(got.Unchecked[1], "между прогонами 3 и остальными") {
		t.Error(err, got.Unchecked)
	}
	base[0].Env.Services["lab"] = Service{CPUSeconds: ptr(130)}
	got, err = Compare(base, variant)
	if err != nil || got.Invalid == "" || got.Concluded() {
		t.Error(err, got.Invalid)
	}
	// A changing load has no windows by the rule: nothing is missing.
	base, variant = old()
	for _, r := range slices.Concat(base, variant) {
		changing(r, "spike")
	}
	got, err = Compare(base, variant)
	if err != nil || len(got.Used) != 3 || len(got.Unchecked) != 0 {
		t.Error(err, got.Used, got.Dropped, got.Unchecked)
	}
}

// changing makes a run of a load that changes.
func changing(r *Record, shape string) {
	r.Shape, r.Limits, r.Verify, r.Env.LabWindowsUs = shape, Limits{}, []string{"valid"}, nil
}

// Under a changing load the processor time of lab depends on the load and the
// knee: the spread is printed and the comparison concludes all the same.
func TestSpreadOfAChangingLoad(t *testing.T) {
	t.Parallel()
	for _, shape := range []string{"step", "spike", "day"} {
		base, variant := sides([]float64{100, 100, 100}, []float64{130, 130, 130})
		for _, r := range slices.Concat(base, variant) {
			changing(r, shape)
		}
		got, err := Compare(base, variant)
		if err != nil {
			t.Fatal(shape, err)
		}
		text := got.Markdown()
		if got.Invalid != "" || !got.Concluded() || strings.Contains(text, "недействительно") {
			t.Error(shape, got.Invalid, text)
		}
		for _, want := range []string{"Справочно: ", "на 30.0 %", "от 100.0 мкс (прогон 1) до 130.0 мкс (прогон 2)", "6: 130.0"} {
			if !strings.Contains(text, want) {
				t.Errorf("%s: no %q in %s", shape, want, text)
			}
		}
	}
	// A constant load has no line of reference, and runs of a changing one
	// beside it do not hide its spread.
	base, variant := sides([]float64{100, 100, 100}, []float64{100, 100, 100})
	if got, err := Compare(base, variant); err != nil || got.Reference != "" {
		t.Error(err, got.Reference)
	}
	base, variant = sides([]float64{100, 130, 500}, []float64{100, 100, 500})
	changing(base[2], "step")
	changing(variant[2], "step")
	got, err := Compare(base, variant)
	if err != nil || !strings.Contains(got.Invalid, "на 30.0 %") || !strings.Contains(got.Reference, "5: 500.0") {
		t.Error(err, got.Invalid, got.Reference)
	}
}
