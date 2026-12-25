package compose_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
