package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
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
