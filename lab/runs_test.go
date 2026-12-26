package main

import (
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"dsp-lab/lab/internal/controltest"
	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/record"
)

// lab seed goes to control over gRPC and HTTP and says what it wrote and how
// long it took.
func TestSeedCommand(t *testing.T) {
	fake := controltest.New(time.Now)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Serve(l)()
	web := httptest.NewServer(fake)
	defer web.Close()
	environ := []string{
		"DSP_CONFIG_DIR=../configs", "DSP_LAB_RUNS_DIR=" + t.TempDir(),
		"DSP_LAB_CONTROL_GRPC=" + l.Addr().String(), "DSP_LAB_CONTROL_URL=" + web.URL,
		"DSP_LAB_CONTROL_ADMIN_URL=" + web.URL, "DSP_LAB_CONTROL_KEY=" + controltest.Key,
	}
	for _, want := range []string{"кампаний: 100, записано новых и изменённых: 100,", "записано новых и изменённых: 0,"} {
		var out, logs strings.Builder
		if code := run(t.Context(), []string{"seed", "--campaigns", "100", "--profiles", "0"}, environ, &out, &logs); code != exitOK {
			t.Fatalf("code %d: %s", code, logs.String())
		}
		if !strings.Contains(out.String(), want) {
			t.Errorf("no %q in %s", want, out.String())
		}
		if strings.Contains(out.String()+logs.String(), controltest.Key) {
			t.Error("the key is printed")
		}
	}
	for _, args := range []string{"seed --campaigns 0", "seed --profiles -2", "seed --campaign 1", "seed extra"} {
		var errs strings.Builder
		if code := run(t.Context(), strings.Fields(args), environ, io.Discard, &errs); code != exitUsage || errs.Len() == 0 {
			t.Errorf("%s: code %d, %q", args, code, errs.String())
		}
	}
	var errs strings.Builder
	if code := run(t.Context(), []string{"seed"}, []string{"DSP_CONFIG_DIR=../configs", environ[1]}, io.Discard, &errs); code != exitError ||
		!strings.Contains(errs.String(), "DSP_LAB_CONTROL_KEY") {
		t.Errorf("code %d: %s", code, errs.String())
	}
	// A wrong key is refused by the API already; a key of a client passes its
	// reads and is refused by the import.
	_, imports := fake.Count()
	for key, want := range map[string]string{
		"a-wrong-key-that-must-not-be-printed-012345": "is refused",
		controltest.ClientKey:                         "is refused (PermissionDenied)",
	} {
		var out, logs strings.Builder
		bad := append(slices.Clone(environ), "DSP_LAB_CONTROL_KEY="+key)
		code := run(t.Context(), []string{"seed", "--campaigns", "100", "--profiles", "0"}, bad, &out, &logs)
		if code != exitError || !strings.Contains(logs.String(), want) || strings.Contains(out.String()+logs.String(), key) {
			t.Errorf("code %d, want %q: %s %s", code, want, out.String(), logs.String())
		}
	}
	if _, got := fake.Count(); got != imports {
		t.Error("a refused key has imported", got-imports)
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
		"verify 1 --check pause":               {exitError, "записан до этапа 2"},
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
		"DSP_LAB_CONTROL_KEY=" + controltest.Key,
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
