package obs

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"go.uber.org/goleak"
)

const helperEnv = "OBS_TEST_MAIN"

// The test binary doubles as a program, so that real signals can be sent to it.
func TestMain(m *testing.M) {
	// Main and MainWith end the process.
	switch os.Getenv(helperEnv) {
	case "":
		goleak.VerifyTestMain(m)
	case "work":
		MainWith("tracker", drainUntilStdinCloses)
	default:
		Main("tracker")
	}
}

func testEnv() []string {
	return []string{"DSP_CONFIG_DIR=../../configs", "DSP_TRACKER_ADMIN_ADDR=127.0.0.1:0"}
}

func get(t *testing.T, client *http.Client, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

// startedAddr reads log lines until the one that carries the bound address.
func startedAddr(t *testing.T, lines *bufio.Scanner) string {
	t.Helper()
	for lines.Scan() {
		var line struct {
			Msg     string `json:"msg"`
			Service string `json:"service"`
			Addr    string `json:"admin_addr"`
		}
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			t.Fatalf("log line is not JSON: %s", lines.Text())
		}
		if line.Msg == "started" {
			if line.Service != "tracker" {
				t.Errorf("service = %q", line.Service)
			}
			return line.Addr
		}
	}
	t.Fatal("the program did not start")
	return ""
}

func checkEndpoints(t *testing.T, client *http.Client, addr string) {
	t.Helper()
	for _, path := range []string{"/healthz", "/readyz", "/debug/pprof/", "/debug/pprof/goroutine"} {
		if code, _ := get(t, client, "http://"+addr+path); code != http.StatusOK {
			t.Errorf("%s: status %d", path, code)
		}
	}
	_, metrics := get(t, client, "http://"+addr+"/metrics")
	for _, want := range []string{"build_info{", `service="tracker"`, "go_goroutines"} {
		if !strings.Contains(metrics, want) {
			t.Errorf("/metrics has no %q", want)
		}
	}
}

func TestRunServesAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader, writer := io.Pipe()
	const secret = "hunter2hunter2"
	var logs strings.Builder
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, "tracker", append(testEnv(), "DSP_TOKEN_KEYS="+secret), writer)
		_ = writer.Close()
	}()

	lines := bufio.NewScanner(io.TeeReader(reader, &logs))
	addr := startedAddr(t, lines)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	checkEndpoints(t, client, addr)

	cancel()
	for lines.Scan() {
		continue
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), secret) {
		t.Errorf("secret in the log:\n%s", logs.String())
	}
}

func TestSignalsStopWithZeroCode(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0])
			cmd.Env = append(testEnv(), helperEnv+"=1")
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			lines := bufio.NewScanner(out)
			startedAddr(t, lines)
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

func TestRunFailsOnBadSettings(t *testing.T) {
	const leak = "hunter2hunter2"
	env := append(testEnv(), "DSP_TOKEN_KEYS="+leak, "DSP_TRACKER_NOPE="+leak)
	var logs strings.Builder
	err := Run(t.Context(), "tracker", env, &logs)
	if err == nil || !strings.Contains(err.Error(), "DSP_TRACKER_NOPE") {
		t.Fatalf("got %v", err)
	}
	if strings.Contains(err.Error()+logs.String(), leak) {
		t.Error("a value leaked")
	}
}

func TestListenErrorsNameTheSettingWithoutTheValue(t *testing.T) {
	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()

	const leak = "hunter2secret"
	for _, tc := range []struct {
		name, addr string
		want       error
	}{
		{"no port", leak, errBadAddress},
		{"unknown port", "127.0.0.1:" + leak, errBadAddress},
		{"unknown host", leak + ".invalid:0", errBadAddress},
		{"port in use", busy.Addr().String(), syscall.EADDRINUSE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs strings.Builder
			env := []string{"DSP_CONFIG_DIR=../../configs", "DSP_TRACKER_ADMIN_ADDR=" + tc.addr}
			err := Run(t.Context(), "tracker", env, &logs)
			if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), "tracker.admin_addr") {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			NewLogger(&logs, "tracker").Error("program failed", "error", err.Error()) // as Main does
			if strings.Contains(logs.String(), leak) || strings.Contains(logs.String(), tc.addr) {
				t.Errorf("the value is in the log: %s", logs.String())
			}
		})
	}
}

func TestReadyzFollowsState(t *testing.T) {
	ready := false
	handler := NewAdminHandler(NewRegistry("tracker"), func() bool { return ready })
	status := func(path string) int {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	if got := status("/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz while not ready: %d", got)
	}
	if got := status("/healthz"); got != http.StatusOK {
		t.Errorf("/healthz while not ready: %d", got)
	}
	ready = true
	if got := status("/readyz"); got != http.StatusOK {
		t.Errorf("/readyz while ready: %d", got)
	}
}
