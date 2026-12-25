package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/snapfile"
)

// lab seed makes the campaigns of the scenario of a run.
func TestSeedOfARun(t *testing.T) {
	write := func(args ...string) (active, asap int, domains string) {
		t.Helper()
		dir := t.TempDir()
		environ := []string{"DSP_CONFIG_DIR=../configs", "DSP_PROFILE=laptop", "DSP_LAB_FILES_DIR=" + dir}
		var logs strings.Builder
		args = append([]string{"seed", "--campaigns", "100"}, args...)
		if code := run(t.Context(), args, environ, &logs, io.Discard); code != exitOK {
			t.Fatalf("code %d: %s", code, logs.String())
		}
		_, snap, err := snapfile.Read(dir)
		if err != nil {
			t.Fatal(err)
		}
		var all strings.Builder
		for _, c := range snap.Campaigns {
			if c.Active {
				active++
			}
			if c.PacingAsap {
				asap++
			}
			all.WriteString(c.Targeting.String())
		}
		return active, asap, all.String()
	}
	active, asap, base := write("--scenario", "steady")
	if active != 100 || asap != 100 {
		t.Error(active, asap)
	}
	active, asap, _ = write("--scenario", "steady", "--set", "active_campaigns=10", "--set", "budgets.pacing=even")
	if active != 10 || asap != 0 {
		t.Error(active, asap)
	}
	if _, _, same := write("--scenario", "steady", "--seed", "1"); same != base {
		t.Error("the seed of the file gives other campaigns")
	}
	if _, _, other := write("--scenario", "steady", "--seed", "2"); other == base {
		t.Error("another seed gives the same campaigns")
	}
}

// verify, report and compare work from the records alone; the exit code is 0
// only without violations.
func TestCommandsOnRecords(t *testing.T) {
	runs := t.TempDir()
	cpu := 100.0
	for _, id := range []string{"1", "2", "3", "4", "5", "6", "7"} {
		r := &record.Record{
			RunID: id, Scenario: "steady", Shape: "const", Verify: []string{"valid"}, LogsSearched: true,
			Exchange: &exchange.Result{Total: exchange.Summary{Counts: exchange.Counts{Sent: 10, Won: 9}, P99Us: 1000}},
			Bidder:   record.Bidder{CPUUsPerRequest: &cpu},
		}
		if id == "7" {
			r.Invalid = []string{"swap"}
		}
		if err := os.Mkdir(filepath.Join(runs, id), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := record.Write(runs, r); err != nil {
			t.Fatal(err)
		}
	}
	environ := []string{"DSP_LAB_RUNS_DIR=" + runs}
	for args, want := range map[string]struct {
		code int
		out  string
	}{
		"verify 1":                             {exitOK, "valid"},
		"verify 1 --check valid":               {exitOK, "valid"},
		"verify 1 --check pause":               {exitError, "skipped"},
		"verify 7":                             {exitError, "swap"},
		"verify 7 --check latency":             {exitError, "swap"},
		"verify 7 --check valid":               {exitError, "swap"},
		"verify 9":                             {exitError, ""},
		"verify ../1":                          {exitError, ""},
		"verify":                               {exitUsage, ""},
		"report 7":                             {exitOK, "report.md"},
		"report 9":                             {exitError, ""},
		"compare --base 1,3,5 --variant 2,4,6": {exitOK, "не видно разницы"},
		"compare --base 1,3,5 --variant 2,4,7": {exitError, "Не участвует 5/7"},
		"compare --base 1,3 --variant 2,4":     {exitError, "вывода нет"},
		"compare --base 1":                     {exitUsage, ""},
		"compare 1":                            {exitUsage, ""},
		"run":                                  {exitUsage, ""},
		"run --rps 5":                          {exitUsage, ""},
		"ab steady --variant env.redis.A=1":    {exitUsage, ""},
		"run steady --rps five":                {exitUsage, ""},
	} {
		var out, errs strings.Builder
		if code := run(t.Context(), strings.Fields(args), environ, &out, &errs); code != want.code ||
			!strings.Contains(out.String(), want.out) {
			t.Errorf("%s: code %d, want %d; %s %s", args, code, want.code, out.String(), errs.String())
		}
	}
	if data, err := os.ReadFile(filepath.Join(runs, "7", record.ReportFile)); err != nil ||
		!strings.Contains(string(data), "НЕДЕЙСТВИТЕЛЕН") {
		t.Error(err)
	}
}

// Without the stand lab run stops before it touches anything.
func TestRunWithoutTheStand(t *testing.T) {
	runs := t.TempDir()
	environ := []string{
		"DSP_CONFIG_DIR=../configs", "DSP_LAB_RUNS_DIR=" + runs, "DSP_LAB_EXCHANGE_URL=http://127.0.0.1:1",
	}
	for _, args := range []string{"run steady", "ab steady --pairs 1"} {
		var errs strings.Builder
		if code := run(t.Context(), strings.Fields(args), environ, io.Discard, &errs); code != exitError ||
			!strings.Contains(errs.String(), "lab exchange does not answer") {
			t.Error(args, code, errs.String())
		}
	}
	entries, err := os.ReadDir(runs)
	if err != nil || len(entries) != 1 || entries[0].Name() != ".lock" {
		t.Error(entries, err)
	}
}
