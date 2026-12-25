package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/record"
)

func TestCPUOfAServiceIsTheDifferenceOfTwoReadings(t *testing.T) {
	t.Parallel()
	read := func(cpu time.Duration) map[string]host.Cgroup { return map[string]host.Cgroup{"k": {CPU: cpu}} }
	nothing := map[string]host.Cgroup{}
	for name, tc := range map[string]struct {
		from, to  map[string]host.Cgroup
		restarted []string
		want      float64 // below zero: none
	}{
		"used":            {read(time.Second), read(3 * time.Second), nil, 2},
		"idle":            {read(time.Second), read(time.Second), nil, 0},
		"other restarted": {read(time.Second), read(3 * time.Second), []string{"other"}, 2},
		"not read before": {nothing, read(3 * time.Second), nil, -1},
		"not read after":  {read(time.Second), nothing, nil, -1},
		"never read":      {nil, nil, nil, -1},
		"counter reset":   {read(3 * time.Second), read(time.Second), nil, -1},
		"recreated":       {read(time.Second), read(3 * time.Second), []string{"kafka"}, -1},
	} {
		s := &session{restarts: tc.restarted}
		got := s.cpuSeconds("kafka", "k", tc.from, tc.to)
		switch {
		case tc.want < 0 && got != nil:
			t.Errorf("%s: %v, want none", name, *got)
		case tc.want >= 0 && (got == nil || *got != tc.want):
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// The other services are in the result and the report over the span of the
// measurement; one that cannot be told has no value and spoils nothing.
func TestCPUOfTheOtherServices(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, runs := newStand(t), t.TempDir()
		s.machine = func(m *machineState, since time.Duration) {
			m.cpu["kafka1"] = since / 2
			m.cpu["clickhouse1"] = time.Hour - since // goes back
		}
		rec := must(t, s.runner(runs), options())
		if len(rec.Invalid) > 0 || !record.Verify(rec, "").Passed() {
			t.Fatal(rec.Invalid)
		}
		services := rec.Env.Services
		kafka, lab := services["kafka"].CPUSeconds, services["lab"].CPUSeconds
		// kafka takes half of a core and lab a fifth, over the same span.
		if kafka == nil || lab == nil || *lab <= 0 || *kafka / *lab < 2.45 || *kafka / *lab > 2.55 {
			t.Fatal(kafka, lab)
		}
		if services["clickhouse"].CPUSeconds != nil || services["clickhouse"].MemoryBytes == 0 {
			t.Errorf("%+v", services["clickhouse"])
		}
		report, err := os.ReadFile(filepath.Join(runs, rec.RunID, record.ReportFile))
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{
			"| Процессор `lab` на запрос | ", "| Процессор `kafka` за замер | ", "| Процессор `clickhouse` за замер | не измерен |",
		} {
			if !strings.Contains(string(report), want) {
				t.Errorf("no %q in\n%s", want, report)
			}
		}
		if strings.Contains(string(report), "| Процессор `lab` на запрос | не измерен |") {
			t.Error("lab is not measured")
		}
	})
}
