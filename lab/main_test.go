package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"go.uber.org/goleak"
)

const helperEnv = "LAB_TEST_MAIN"

// The test binary doubles as the program, so that real signals and exit codes
// can be checked.
func TestMain(m *testing.M) {
	if os.Getenv(helperEnv) != "" {
		main()
	}
	goleak.VerifyTestMain(m)
}

func program(t *testing.T, env []string, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(env, helperEnv+"=1")
	return cmd
}

func TestSignalsStopWithZeroCode(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			cmd := program(t, []string{
				"DSP_LAB_ADMIN_ADDR=127.0.0.1:0",
				"DSP_LAB_RUN_ID=r1", "DSP_LAB_TIME_SCALE=60", "DSP_LAB_EPOCH_MS=1", "DSP_LAB_STARTED_MS=2",
				"DSP_BIDDER_NOPE=1",
			})
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			lines := bufio.NewScanner(out)
			if !lines.Scan() {
				t.Fatal("the program did not start")
			}
			var first struct {
				Msg     string `json:"msg"`
				Service string `json:"service"`
				Version string `json:"version"`
				Addr    string `json:"admin_addr"`
			}
			if err := json.Unmarshal(lines.Bytes(), &first); err != nil {
				t.Fatalf("log line is not JSON: %s", lines.Text())
			}
			if first.Msg != "started" || first.Service != "lab" || first.Version == "" ||
				!strings.HasPrefix(first.Addr, "127.0.0.1:") {
				t.Errorf("first line: %s", lines.Text())
			}
			if err := cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			var rest strings.Builder
			for lines.Scan() {
				rest.WriteString(lines.Text() + "\n")
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("exit: %v\n%s", err, rest.String())
			}
			if !strings.Contains(rest.String(), `"msg":"stopped"`) {
				t.Errorf("no clean stop in the log:\n%s", rest.String())
			}
		})
	}
}

// lab exchange serves the control of the runs and stops on a signal. It asks
// ClickHouse for nothing until a run starts.
func TestExchangeServesControl(t *testing.T) {
	const password = "hunter2hunter2"
	cmd := program(t, []string{
		"DSP_LAB_ADMIN_ADDR=127.0.0.1:0", "DSP_CONFIG_DIR=../configs", "DSP_PROFILE=laptop",
		"DSP_LAB_CLICKHOUSE_ADDR=127.0.0.1:1", "DSP_LAB_CLICKHOUSE_USER=lab", "DSP_LAB_CLICKHOUSE_PASSWORD=" + password,
		"DSP_LAB_BIDDER_URL=http://127.0.0.1:1",
	}, "exchange")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	if !lines.Scan() {
		t.Fatal("the program did not start")
	}
	var first struct {
		Msg  string `json:"msg"`
		Addr string `json:"admin_addr"`
	}
	if err := json.Unmarshal(lines.Bytes(), &first); err != nil || first.Msg != "started" {
		t.Fatalf("first line: %s", lines.Text())
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+first.Addr+"/run", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || !strings.Contains(string(body), `"state":"idle"`) {
		t.Error(resp.Status, string(body), err)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	var rest strings.Builder
	for lines.Scan() {
		rest.WriteString(lines.Text() + "\n")
	}
	if err := cmd.Wait(); err != nil || strings.Contains(rest.String(), password) {
		t.Fatalf("exit: %v\n%s", err, rest.String())
	}
}

func TestExchangeSettings(t *testing.T) {
	clickhouse := []string{
		"DSP_LAB_CLICKHOUSE_ADDR=a:1", "DSP_LAB_CLICKHOUSE_USER=lab", "DSP_LAB_CLICKHOUSE_PASSWORD=x",
	}
	for name, tc := range map[string]struct {
		environ []string
		want    string
	}{
		"no store":    {nil, "DSP_LAB_CLICKHOUSE_ADDR"},
		"no settings": {append([]string{"DSP_CONFIG_DIR=nowhere"}, clickhouse...), "read settings"},
	} {
		var logs strings.Builder
		if code := run(t.Context(), []string{"exchange"}, tc.environ, &logs, io.Discard); code != exitError {
			t.Errorf("%s: code %d", name, code)
		}
		if !strings.Contains(logs.String(), tc.want) {
			t.Errorf("%s: log %s", name, logs.String())
		}
	}
}

func TestUnknownArgumentFails(t *testing.T) {
	for _, arg := range []string{"verify", "--help"} {
		cmd := program(t, nil, arg)
		var stderr strings.Builder
		cmd.Stderr = &stderr
		var exit *exec.ExitError
		if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != exitUsage {
			t.Errorf("%s: %v", arg, err)
		}
		if !strings.Contains(stderr.String(), `unknown argument "`+arg+`"`) {
			t.Errorf("%s: stderr %q", arg, stderr.String())
		}
	}
}

func TestBadSettingsFail(t *testing.T) {
	const value = "hunter2hunter2"
	for _, tc := range []struct {
		name    string
		environ []string
		want    string
	}{
		{"bad address", []string{"DSP_LAB_ADMIN_ADDR=" + value}, "DSP_LAB_ADMIN_ADDR"},
		{"typo", []string{"DSP_LAB_TIME_SCAL=" + value}, "unknown settings: DSP_LAB_TIME_SCAL\""},
		{"two, one order", []string{"DSP_LAB_B=" + value, "DSP_LAB_A=" + value}, "unknown settings: DSP_LAB_A, DSP_LAB_B\""},
		{"two, other order", []string{"DSP_LAB_A=" + value, "DSP_LAB_B=" + value}, "unknown settings: DSP_LAB_A, DSP_LAB_B\""},
	} {
		var logs strings.Builder
		if code := run(t.Context(), nil, tc.environ, &logs, io.Discard); code != exitError {
			t.Errorf("%s: code %d", tc.name, code)
		}
		if !strings.Contains(logs.String(), `"msg":"program failed"`) || !strings.Contains(logs.String(), tc.want) {
			t.Errorf("%s: log %s", tc.name, logs.String())
		}
		if strings.Contains(logs.String(), value) {
			t.Errorf("%s: a value is in the log: %s", tc.name, logs.String())
		}
	}
}

func TestAdminAddr(t *testing.T) {
	for _, tc := range []struct {
		environ []string
		want    string
	}{
		{nil, ":9090"},
		{[]string{"DSP_LAB_ADMIN_ADDR="}, ":9090"},
		{[]string{"DSP_LAB_ADMIN_ADDR=127.0.0.1:9191"}, "127.0.0.1:9191"},
	} {
		if got := adminAddr(tc.environ); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.environ, got, tc.want)
		}
	}
}
