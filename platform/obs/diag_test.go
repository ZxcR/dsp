package obs

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"testing"
	"time"

	"dsp-lab/platform/config"
)

func testConfig(t *testing.T, env ...string) *config.Config {
	t.Helper()
	cfg, err := config.Load(append(testEnv(), env...))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func testApp(t *testing.T, log io.Writer, env ...string) *App {
	t.Helper()
	return newApp(testConfig(t, env...), "tracker", NewLogger(log, "tracker"))
}

func serveOnce(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// stuckWriter holds the first Write until released.
type stuckWriter struct {
	*httptest.ResponseRecorder
	writing, release chan struct{}
	stuck            bool
}

func (w *stuckWriter) Write(p []byte) (int, error) {
	if !w.stuck {
		w.stuck = true
		close(w.writing)
		<-w.release
	}
	return w.ResponseRecorder.Write(p)
}

func TestTraceRecorder(t *testing.T) {
	app := testApp(t, io.Discard)
	handler := app.handler()
	if got := serveOnce(handler, TracePath).Code; got != http.StatusNotFound {
		t.Fatalf("before EnableTrace: %d", got)
	}
	if err := app.EnableTrace(); err != nil {
		t.Fatal(err)
	}
	defer app.stopTrace()
	if err := app.EnableTrace(); err != nil {
		t.Errorf("the second EnableTrace: %v", err)
	}
	if err := testApp(t, io.Discard).EnableTrace(); err == nil {
		t.Error("a process has one recorder")
	}
	rec := serveOnce(handler, TracePath)
	if rec.Code != http.StatusOK || !bytes.HasPrefix(rec.Body.Bytes(), []byte("go 1.")) {
		t.Fatalf("status %d, %d bytes", rec.Code, rec.Body.Len())
	}

	first := &stuckWriter{ResponseRecorder: httptest.NewRecorder(), writing: make(chan struct{}), release: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(first, httptest.NewRequest(http.MethodGet, TracePath, nil))
	}()
	<-first.writing
	if got := serveOnce(handler, TracePath).Code; got != http.StatusServiceUnavailable {
		t.Errorf("while another request reads the trace: %d", got)
	}
	close(first.release)
	<-done
	if first.Code != http.StatusOK {
		t.Errorf("the first request: %d", first.Code)
	}

	app.stopTrace()
	if got := serveOnce(handler, TracePath).Code; got != http.StatusNotFound {
		t.Errorf("after the stop: %d", got)
	}
}

type upload struct {
	path, name string
	heap       bool
}

// fakePyroscope answers with code and passes on what it received.
func fakePyroscope(t *testing.T, code int) (string, <-chan upload) {
	t.Helper()
	uploads := make(chan upload, 100)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := upload{path: r.URL.Path, name: r.URL.Query().Get("name")}
		if file, _, err := r.FormFile("sample_type_config"); err == nil {
			_ = file.Close()
			u.heap = true
		}
		uploads <- u
		w.WriteHeader(code)
	}))
	t.Cleanup(server.Close)
	return server.URL, uploads
}

func drain(uploads <-chan upload) []upload {
	var all []upload
	for len(uploads) > 0 {
		all = append(all, <-uploads)
	}
	return all
}

func TestProfilesAreSent(t *testing.T) {
	address, uploads := fakePyroscope(t, http.StatusOK)
	var log syncBuffer
	app := testApp(t, &log, "DSP_OBS_PYROSCOPE_URL="+address, "DSP_LAB_RUN_ID=run-7")
	runtime.GC() // the heap profile is sent only after a collection
	stop := startProfiles(app, "tracker", time.Hour)

	// The profiler holds the CPU profile; a request for one must still work.
	waitCPUProfile(t)
	rec := serveOnce(app.handler(), "/debug/pprof/profile?seconds=1")
	if rec.Code != http.StatusOK || !bytes.HasPrefix(rec.Body.Bytes(), []byte{0x1f, 0x8b}) {
		t.Errorf("/debug/pprof/profile: %d %q", rec.Code, rec.Body.String())
	}
	runtime.GC()
	stop() // sends what was collected

	var cpu, heap bool
	for _, u := range drain(uploads) {
		for _, label := range []string{"tracker{", "service=tracker", "run_id=run-7", "version=" + version()} {
			if !strings.Contains(u.name, label) {
				t.Errorf("name %q has no %q", u.name, label)
			}
		}
		if u.path != "/ingest" {
			t.Errorf("path %q", u.path)
		}
		cpu, heap = cpu || !u.heap, heap || u.heap
	}
	if !cpu || !heap {
		t.Errorf("cpu sent %v, memory sent %v", cpu, heap)
	}
	if log.String() != "" {
		t.Errorf("log: %s", log.String())
	}
	// Stopped: the CPU profile of the runtime is free again.
	if rec := serveOnce(app.handler(), "/debug/pprof/profile?seconds=1"); rec.Code != http.StatusOK {
		t.Errorf("/debug/pprof/profile after the stop: %d", rec.Code)
	}
}

func TestProfilesOffWithoutAddress(t *testing.T) {
	app := testApp(t, io.Discard)
	stop := startProfiles(app, "tracker", time.Hour)
	defer stop()
	// Nobody holds the CPU profile: the handler of the standard library would work.
	if err := profileIsFree(); err != nil {
		t.Error(err)
	}
}

func TestPyroscopeFailuresAreLoggedWithoutTheAddress(t *testing.T) {
	refused, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "http://" + refused.Addr().String() + "/hunter2"
	if err := refused.Close(); err != nil {
		t.Fatal(err)
	}
	broken, _ := fakePyroscope(t, http.StatusInternalServerError)

	for name, tc := range map[string]struct{ address, problem string }{
		"refused":       {closed, "upload profile: connection refused"},
		"answers 500":   {broken + "/hunter2", "upload profile: the server answered 500"},
		"cloud address": {"http://hunter2.pyroscope.cloud", "cannot start"},
	} {
		t.Run(name, func(t *testing.T) {
			var log syncBuffer
			app := testApp(t, &log, "DSP_OBS_PYROSCOPE_URL="+tc.address)
			startProfiles(app, "tracker", time.Hour)()
			if !strings.Contains(log.String(), tc.problem) {
				t.Errorf("no %q in: %s", tc.problem, log.String())
			}
			u, err := url.Parse(tc.address)
			if err != nil {
				t.Fatal(err)
			}
			for _, secret := range []string{"hunter2", u.Host} {
				if strings.Contains(log.String(), secret) {
					t.Errorf("%q is in the log: %s", secret, log.String())
				}
			}
			if got := len(slices.Collect(strings.Lines(log.String()))); got != 1 {
				t.Errorf("%d records, want 1", got)
			}
		})
	}
}

// A Pyroscope that does not answer must not hold the program for long.
func TestStopDoesNotWaitForSilentPyroscope(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	var log syncBuffer
	stop := startProfiles(testApp(t, &log, "DSP_OBS_PYROSCOPE_URL="+server.URL), "tracker", time.Hour)
	start := time.Now()
	stop()
	if took := time.Since(start); took >= profileTimeout {
		t.Errorf("stop took %s", took)
	}
}

func profileIsFree() error {
	if err := pprof.StartCPUProfile(io.Discard); err != nil {
		return err
	}
	pprof.StopCPUProfile()
	return nil
}

// waitCPUProfile waits until somebody has started a CPU profile; the profiler
// does it in the background. Looking for the goroutine that writes the profile
// does not get in its way, as trying to start one would.
func waitCPUProfile(t *testing.T) {
	t.Helper()
	var stacks bytes.Buffer
	start := time.Now()
	for !strings.Contains(stacks.String(), "runtime/pprof.profileWriter") {
		if time.Since(start) > 10*time.Second {
			t.Fatal("no CPU profile was started")
		}
		runtime.Gosched()
		stacks.Reset()
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			t.Fatal(err)
		}
	}
}
