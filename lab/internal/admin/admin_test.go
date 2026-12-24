package admin

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type server struct {
	addr   string
	lines  *bufio.Scanner
	cancel context.CancelFunc
	done   chan error
}

// start runs the server on a free port and waits until it has started.
func start(t *testing.T, drain func()) *server {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	reader, writer := io.Pipe()
	s := &server{lines: bufio.NewScanner(reader), cancel: cancel, done: make(chan error, 1)}
	go func() {
		s.done <- serve(ctx, "127.0.0.1:0", slog.New(slog.NewJSONHandler(writer, nil)), drain)
		_ = writer.Close()
	}()
	s.addr = s.waitFor(t, "started")
	return s
}

// waitFor reads log lines up to the message and returns its admin_addr.
func (s *server) waitFor(t *testing.T, msg string) string {
	t.Helper()
	for s.lines.Scan() {
		var line struct {
			Msg  string `json:"msg"`
			Addr string `json:"admin_addr"`
		}
		if err := json.Unmarshal(s.lines.Bytes(), &line); err != nil {
			t.Fatalf("log line is not JSON: %s", s.lines.Text())
		}
		if line.Msg == msg {
			return line.Addr
		}
	}
	t.Fatalf("no %q in the log", msg)
	return ""
}

// stop cancels the server, drains its log and checks that it returned no error.
func (s *server) stop(t *testing.T) {
	t.Helper()
	s.cancel()
	for s.lines.Scan() {
		continue
	}
	if err := <-s.done; err != nil {
		t.Fatal(err)
	}
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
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

func TestServesAndStops(t *testing.T) {
	Version = "1.2.3"
	t.Cleanup(func() { Version = "" })
	s := start(t, func() {})

	for _, path := range []string{"/healthz", "/readyz", "/debug/pprof/", "/debug/pprof/goroutine"} {
		if code, _ := get(t, "http://"+s.addr+path); code != http.StatusOK {
			t.Errorf("%s: status %d", path, code)
		}
	}
	_, metrics := get(t, "http://"+s.addr+"/metrics")
	buildInfo := `build_info{goversion="` + runtime.Version() + `",service="lab",version="1.2.3"} 1`
	for _, want := range []string{buildInfo, "go_goroutines", "process_cpu_seconds_total"} {
		if !strings.Contains(metrics, want) {
			t.Errorf("/metrics has no %q", want)
		}
	}
	s.stop(t)
}

func TestReadyzDuringStop(t *testing.T) {
	draining, release := make(chan struct{}), make(chan struct{})
	s := start(t, func() {
		close(draining)
		<-release
	})
	s.cancel()
	s.waitFor(t, "stopping")
	<-draining

	if code, _ := get(t, "http://"+s.addr+"/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("/readyz while stopping: %d", code)
	}
	if code, _ := get(t, "http://"+s.addr+"/healthz"); code != http.StatusOK {
		t.Errorf("/healthz while stopping: %d", code)
	}
	close(release)
	s.stop(t)
}

func TestListenErrorsHideTheAddress(t *testing.T) {
	s := start(t, func() {})
	for _, tc := range []struct{ name, addr, secret, want string }{
		{"busy port", s.addr, s.addr, "port is already in use"},
		{"no port", "hunter2", "hunter2", "invalid address"},
		{"port out of range", "127.0.0.1:987654", "987654", "invalid address"},
		{"unknown port name", "127.0.0.1:hunter2", "hunter2", "invalid address"},
		{"unknown host", "hunter2.invalid:0", "hunter2", "invalid address"},
		// 192.0.2.0/24 is reserved for documentation: no host has it.
		{"foreign address", "192.0.2.1:0", "192.0.2.1", "assign requested address"},
	} {
		err := Run(t.Context(), tc.addr, slog.New(slog.DiscardHandler))
		if err == nil {
			t.Errorf("%s: no error", tc.name)
			continue
		}
		msg := err.Error()
		if !strings.Contains(msg, AddrSetting) || !strings.Contains(msg, tc.want) {
			t.Errorf("%s: %q", tc.name, msg)
		}
		if strings.Contains(msg, tc.secret) {
			t.Errorf("%s: the value is in %q", tc.name, msg)
		}
	}
	s.stop(t)
}

// A mode of lab adds its routes and metrics to the admin address.
func TestExtension(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader, writer := io.Pipe()
	s := &server{lines: bufio.NewScanner(reader), cancel: cancel, done: make(chan error, 1)}
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "lab_extension_test", Help: "Test."})
	go func() {
		s.done <- serve(ctx, "127.0.0.1:0", slog.New(slog.NewJSONHandler(writer, nil)), func() {}, Extension{
			Metrics: func(r prometheus.Registerer) { r.MustRegister(gauge) },
			Routes: func(mux *http.ServeMux) {
				mux.HandleFunc("GET /extra", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "extra") })
			},
		})
		_ = writer.Close()
	}()
	s.addr = s.waitFor(t, "started")
	if code, body := get(t, "http://"+s.addr+"/extra"); code != http.StatusOK || body != "extra" {
		t.Error(code, body)
	}
	if code, body := get(t, "http://"+s.addr+"/metrics"); code != http.StatusOK || !strings.Contains(body, "lab_extension_test") {
		t.Error(code)
	}
	s.stop(t)
}
