package compose_test

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// results writes the output of six runs of two benchmarks as go test prints it.
func results(t *testing.T, cpu string, ns, allocs int, more ...string) string {
	t.Helper()
	text := "goos: linux\ngoarch: amd64\npkg: dsp-lab/x\ncpu: " + cpu + "\n"
	for i := range 6 {
		text += fmt.Sprintf("BenchmarkA-4 100 %d ns/op %d B/op %d allocs/op\n", ns+i, allocs*8, allocs)
		text += fmt.Sprintf("BenchmarkB-4 100 %d ns/op 0 B/op 0 allocs/op\n", 500+i)
		for _, name := range more {
			text += fmt.Sprintf("Benchmark%s-4 100 %d ns/op\n", name, 50+i)
		}
	}
	path := filepath.Join(t.TempDir(), "results.txt")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func bench(t *testing.T, env ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("sh", "../../tools/bench.sh")
	cmd.Env = append(append(os.Environ(), "SAVE=", "BENCH_MAX_SLOWDOWN="), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// "make bench" fails on what got worse, and only on that.
func TestBenchComparison(t *testing.T) {
	// Read here only for the test cache, which does not see what sh reads.
	if _, err := os.ReadFile("../../tools/bench.sh"); err != nil {
		t.Fatal(err)
	}
	base := results(t, "C", 1000, 4, "Extra")
	for name, c := range map[string]struct {
		new   string
		limit string
		fail  string // "" means success
		print string
	}{
		"same":            {new: results(t, "C", 1000, 4, "Extra")},
		"within":          {new: results(t, "C", 1050, 4, "Extra")},
		"faster":          {new: results(t, "C", 700, 2, "Extra")},
		"slower":          {new: results(t, "C", 1300, 4, "Extra"), fail: "FAIL worse: dsp-lab/x A-4 sec/op"},
		"allowed":         {new: results(t, "C", 1300, 4, "Extra"), limit: "50"},
		"allocations":     {new: results(t, "C", 1000, 9, "Extra"), fail: "FAIL worse: dsp-lab/x A-4 allocs/op"},
		"one is gone":     {new: results(t, "C", 1000, 4), fail: "FAIL not measured now: dsp-lab/x Extra-4 sec/op"},
		"one is new":      {new: results(t, "C", 1000, 4, "Extra", "More"), print: "new, not in the baseline: dsp-lab/x More-4"},
		"another machine": {new: results(t, "D", 1000, 4, "Extra"), fail: "FAIL nothing to compare"},
		"bad limit":       {new: results(t, "C", 1000, 4, "Extra"), limit: "ten", fail: "BENCH_MAX_SLOWDOWN"},
	} {
		out, err := bench(t, "BENCH_BASELINE="+base, "BENCH_NEW="+c.new, "BENCH_MAX_SLOWDOWN="+c.limit)
		if c.fail == "" && (err != nil || !strings.Contains(out, c.print)) {
			t.Errorf("%s: %v: %s", name, err, out)
		}
		if c.fail != "" && (err == nil || !strings.Contains(out, c.fail)) {
			t.Errorf("%s: want %q: %v: %s", name, c.fail, err, out)
		}
	}
}

func TestBenchBaseline(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "bench", "baseline.txt")
	now := results(t, "C", 1000, 4)

	out, err := bench(t, "BENCH_BASELINE="+missing, "BENCH_NEW="+now)
	if err == nil || !strings.Contains(out, "make bench SAVE=1") {
		t.Errorf("without a baseline: %v: %s", err, out)
	}
	if out, err = bench(t, "BENCH_BASELINE="+missing, "BENCH_NEW="+now, "SAVE=1"); err != nil {
		t.Fatalf("save: %v: %s", err, out)
	}
	saved, err1 := os.ReadFile(missing)
	want, err2 := os.ReadFile(now)
	if err1 != nil || err2 != nil || string(saved) != string(want) {
		t.Errorf("saved %q, %v, %v", saved, err1, err2)
	}

	// A run without any benchmark is not a success and writes nothing.
	empty := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(empty, []byte("PASS\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err = bench(t, "BENCH_BASELINE="+missing, "BENCH_NEW="+empty, "SAVE=1")
	if err == nil || !strings.Contains(out, "no benchmark ran") {
		t.Errorf("empty run: %v: %s", err, out)
	}
}

// named writes runs results of each benchmark of each package.
func named(t *testing.T, runs int, ns map[string]int) string {
	t.Helper()
	text := "goos: linux\ngoarch: amd64\ncpu: C\n"
	for _, key := range slices.Sorted(maps.Keys(ns)) {
		pkg, name, _ := strings.Cut(key, " ")
		text += "pkg: dsp-lab/" + pkg + "\n"
		for i := range runs {
			text += fmt.Sprintf("Benchmark%s-4 100 %d ns/op\n", name, ns[key]+i)
		}
	}
	path := filepath.Join(t.TempDir(), "results.txt")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// benchstat shows one column for a package that only one side has, and quotes a
// name with a comma.
func TestBenchColumnsAndNames(t *testing.T) {
	if _, err := os.ReadFile("../../tools/bench.sh"); err != nil {
		t.Fatal(err)
	}
	base := named(t, 6, map[string]int{"x A/a,b": 1000, "x B": 500})
	out, err := bench(t, "BENCH_BASELINE="+base,
		"BENCH_NEW="+named(t, 6, map[string]int{"x A/a,b": 1000, "x B": 500, "y C": 50}))
	if err != nil || !strings.Contains(out, "new, not in the baseline: dsp-lab/y C-4 sec/op") || strings.Contains(out, "FAIL") {
		t.Errorf("a new package: %v: %s", err, out)
	}
	out, err = bench(t, "BENCH_BASELINE="+named(t, 6, map[string]int{"x B": 500, "y C": 50}),
		"BENCH_NEW="+named(t, 6, map[string]int{"x B": 500}))
	if err == nil || !strings.Contains(out, "FAIL not measured now: dsp-lab/y C-4 sec/op") {
		t.Errorf("a package that is gone: %v: %s", err, out)
	}
	out, err = bench(t, "BENCH_BASELINE="+base,
		"BENCH_NEW="+named(t, 6, map[string]int{"x A/a,b": 5000, "x B": 500}))
	if err == nil || !strings.Contains(out, "FAIL worse: dsp-lab/x A/a,b-4 sec/op") {
		t.Errorf("a name with a comma: %v: %s", err, out)
	}
}

// With fewer than 6 results benchstat calls nothing significant: five times
// slower would pass.
func TestBenchNeedsSixResults(t *testing.T) {
	if _, err := os.ReadFile("../../tools/bench.sh"); err != nil {
		t.Fatal(err)
	}
	six := named(t, 6, map[string]int{"x A": 100})
	slow := named(t, 3, map[string]int{"x A": 500})
	short := named(t, 5, map[string]int{"x A": 100})
	saved := filepath.Join(t.TempDir(), "baseline.txt")
	for name, env := range map[string][]string{
		"new results":   {"BENCH_BASELINE=" + six, "BENCH_NEW=" + slow},
		"baseline":      {"BENCH_BASELINE=" + short, "BENCH_NEW=" + six},
		"save":          {"BENCH_BASELINE=" + saved, "BENCH_NEW=" + short, "SAVE=1"},
		"a run of 3":    {"BENCH_BASELINE=" + six, "BENCH_NEW=", "BENCH_COUNT=3"},
		"saving 3 runs": {"BENCH_BASELINE=" + saved, "BENCH_NEW=", "BENCH_COUNT=3", "SAVE=1"},
	} {
		out, err := bench(t, env...)
		if err == nil || !strings.Contains(out, "6") || strings.Contains(out, "no benchmark got worse") ||
			strings.Contains(out, "written") {
			t.Errorf("%s: %v: %s", name, err, out)
		}
	}
	if _, err := os.Stat(saved); err == nil {
		t.Error("a baseline with too few results was written")
	}
}

// machine makes the command BENCH_SAMPLE: a machine of 16 cores where another
// program keeps busy cores from the sample number from on.
func machine(t *testing.T, busy, from int) string {
	t.Helper()
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
n=$(($(cat %[1]s/n 2>/dev/null || echo 0) + 1))
echo $n >%[1]s/n
idle=$(($(cat %[1]s/idle 2>/dev/null || echo 0) + 16 * 1000000))
[ $n -lt %[2]d ] || idle=$((idle - %[3]d * 1000000))
echo $idle >%[1]s/idle
echo $((n * 10000)) $idle 16
`, dir, from, busy)
	path := filepath.Join(dir, "sample.sh")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return "BENCH_SAMPLE=" + path
}

// A run of the benchmarks: pass after pass, and no verdict when other programs
// loaded the machine. The samples are 2 before, 2 of each pass and 2 after.
func TestBenchRun(t *testing.T) {
	if _, err := os.ReadFile("../../tools/bench.sh"); err != nil {
		t.Fatal(err)
	}
	baseline := filepath.Join(t.TempDir(), "baseline.txt")
	run := func(env ...string) (string, int) {
		t.Helper()
		out, err := bench(t, append([]string{
			"BENCH_BASELINE=" + baseline, "BENCH_NEW=", "BENCH_COUNT=", "BENCH_TIME=1x", "BENCH=.",
			"BENCH_PKGS=./deploy/compose/testdata/bench/...", "BENCH_LOAD_WINDOW=0", "BENCH_MAX_LOAD=",
			// One iteration of nothing: its time says nothing.
			"BENCH_MAX_SLOWDOWN=1000000",
		}, env...)...)
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return out, exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return out, 0
	}

	// Busy before the passes, during the second one and after the last.
	for name, from := range map[string]int{"before the": 2, "during pass 2": 6, "after the": 16} {
		out, code := run(machine(t, 8, from), "SAVE=1")
		if code != 3 || !strings.Contains(out, "INVALID measurement") || !strings.Contains(out, name) {
			t.Errorf("%s: code %d: %s", name, code, out)
		}
		if _, err := os.Stat(baseline); err == nil {
			t.Fatalf("%s: an invalid baseline was written", name)
		}
	}

	// A package whose tests do not start is not left out in silence.
	out, code := run(machine(t, 0, 1), "SAVE=1", "BENCH_TEST_BROKEN=1")
	if code == 0 || !strings.Contains(out, "bench/two do not start") {
		t.Errorf("broken tests: code %d: %s", code, out)
	}
	if _, err := os.Stat(baseline); err == nil {
		t.Fatal("a baseline without a package was written")
	}

	out, code = run(machine(t, 0, 1), "SAVE=1")
	if code != 0 {
		t.Fatalf("save: code %d: %s", code, out)
	}
	saved, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for line := range strings.Lines(string(saved)) {
		if name, _, ok := strings.Cut(line, "-"); ok && strings.HasPrefix(name, "Benchmark") {
			order = append(order, strings.TrimPrefix(name, "Benchmark"))
		}
	}
	// Two packages of two benchmarks, six passes over all of them.
	want := strings.Repeat("First Second First Second ", 6)
	if got := strings.Join(order, " ") + " "; got != want {
		t.Errorf("order %q", got)
	}
	if out, code = run(machine(t, 0, 1)); code != 0 || !strings.Contains(out, "no benchmark got worse") {
		t.Errorf("compare: code %d: %s", code, out)
	}
	// A busy machine says nothing about the code, not even that it got worse.
	if out, code = run(machine(t, 8, 8)); code != 3 || strings.Contains(out, "FAIL") || strings.Contains(out, "got worse by") {
		t.Errorf("compare on a busy machine: code %d: %s", code, out)
	}
}
