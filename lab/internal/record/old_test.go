package record

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A record of an older lab has zeros for what was not read: they are no values,
// and the check of the logs says what it has not looked for.
func TestOldRecord(t *testing.T) {
	t.Parallel()
	runs := t.TempDir()
	const old = `{"run_id":"7","logs_searched":true,"images":{"kafka":{},"grafana":{}},
		"env":{"services":{"bidder":{"cpu_seconds":3},"lab":{"cpu_seconds":2},"kafka":{"cpu_seconds":0,"memory_bytes":1048576}}},
		"bidder":{"requests":100000},
		"exchange":{"total":{"sent":100000,"won":1}}}`
	if err := os.Mkdir(filepath.Join(runs, "7"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runs, "7", File), []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := Read(runs, "7")
	if err != nil {
		t.Fatal(err)
	}
	res, err := Report(runs, r)
	if err != nil {
		t.Fatal(err)
	}
	report := Markdown(res)
	for _, want := range []string{
		"| Процессор `lab` на запрос | 20.0 мкс |", "| Процессор `kafka` за замер | не измерен |",
		"| Процессор `grafana` за замер | не измерен |", "IP и User-Agent в этом прогоне не искались",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("no %q in\n%s", want, report)
		}
	}
	if kafka := r.Env.Services["kafka"]; kafka.CPUSeconds != nil || kafka.MemoryBytes != 1<<20 {
		t.Errorf("%+v", kafka)
	}
}

// A zero that was measured stays one.
func TestMeasuredZeroOfAService(t *testing.T) {
	t.Parallel()
	runs := t.TempDir()
	r := good()
	r.Format, r.Env.Services = Format, map[string]Service{"kafka": {CPUSeconds: ptr(0)}}
	if err := os.Mkdir(filepath.Join(runs, r.RunID), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Write(runs, r); err != nil {
		t.Fatal(err)
	}
	got, err := Read(runs, r.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if v := got.Env.Services["kafka"].CPUSeconds; v == nil || *v != 0 {
		t.Error(v)
	}
	res := NewResult(got)
	if report := Markdown(res); !strings.Contains(report, "| Процессор `kafka` за замер | 0.00 с |") ||
		!strings.Contains(report, "полного User-Agent в логах нет") {
		t.Error(report)
	}
}
