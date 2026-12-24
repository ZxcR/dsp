package obs

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// drainUntilStdinCloses is the work of the test program: it is ready at once
// and, when asked to stop, drains until the test closes its standard input.
func drainUntilStdinCloses(ctx context.Context, app *App) error {
	app.SetReady(true)
	app.Log.Info("working")
	<-ctx.Done()
	_, err := io.Copy(io.Discard, os.Stdin)
	return err
}

func keepAliveLess() *http.Client {
	return &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
}

func status(t *testing.T, addr, path string) int {
	t.Helper()
	code, _ := get(t, keepAliveLess(), "http://"+addr+path)
	return code
}

func waitLine(t *testing.T, lines *bufio.Scanner, message string) {
	t.Helper()
	for lines.Scan() {
		if strings.Contains(lines.Text(), `"msg":"`+message+`"`) {
			return
		}
	}
	t.Fatalf("no %q in the log", message)
}

// A real program: after SIGTERM the port answers, and /readyz says 503, until
// the work returns.
func TestSignalShowsNotReadyWhileWorkDrains(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(testEnv(), helperEnv+"=work")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	addr := startedAddr(t, lines)
	waitLine(t, lines, "working")
	if got := status(t, addr, "/readyz"); got != http.StatusOK {
		t.Errorf("/readyz while working: %d", got)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitLine(t, lines, "stopping")
	if got := status(t, addr, "/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz while draining: %d", got)
	}
	if got := status(t, addr, "/healthz"); got != http.StatusOK {
		t.Errorf("/healthz while draining: %d", got)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	waitLine(t, lines, "stopped")
	if err := cmd.Wait(); err != nil {
		t.Fatalf("exit: %v", err)
	}
}

// startWork runs work in this process and returns the admin address, the way to
// stop it and its result.
func startWork(t *testing.T, work Work, env ...string) (addr string, stop context.CancelFunc, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- RunWith(ctx, "tracker", append(testEnv(), env...), writer, work)
		_ = writer.Close()
	}()
	lines := bufio.NewScanner(reader)
	addr = startedAddr(t, lines)
	read := make(chan struct{})
	go func() {
		defer close(read)
		_, _ = io.Copy(io.Discard, reader)
	}()
	t.Cleanup(func() {
		cancel()
		<-read
	})
	return addr, cancel, done
}

func TestWorkControlsReadiness(t *testing.T) {
	step, stepped := make(chan struct{}), make(chan struct{})
	// A failed test cancels its context: the work must not stay blocked then.
	failed := t.Context().Done()
	pause := func() {
		select {
		case stepped <- struct{}{}:
		case <-failed:
		}
		select {
		case <-step:
		case <-failed:
		}
	}
	addr, stop, result := startWork(t, func(ctx context.Context, app *App) error {
		counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "my_work_total", Help: "x"})
		app.Metrics.MustRegister(counter)
		if app.Config.Lab.RunID != "r1" || app.Errors == nil {
			return errors.New("no settings")
		}
		pause() // not ready yet
		app.SetReady(true)
		pause()
		app.SetReady(false)
		pause()
		app.SetReady(true)
		<-ctx.Done()
		app.SetReady(true) // cannot turn readiness back on
		pause()
		return ctx.Err()
	}, "DSP_LAB_RUN_ID=r1")

	for _, want := range []int{http.StatusServiceUnavailable, http.StatusOK, http.StatusServiceUnavailable} {
		<-stepped
		if got := status(t, addr, "/readyz"); got != want {
			t.Errorf("/readyz: %d, want %d", got, want)
		}
		step <- struct{}{}
	}
	if _, metrics := get(t, keepAliveLess(), "http://"+addr+"/metrics"); !strings.Contains(metrics, "my_work_total") {
		t.Error("the metric of the program is not served")
	}
	stop()
	<-stepped // the work is draining
	if got := status(t, addr, "/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz while draining: %d", got)
	}
	select {
	case err := <-result:
		t.Fatalf("returned before the work did: %v", err)
	default:
	}
	step <- struct{}{}
	if err := <-result; err != nil {
		t.Fatalf("a work that returns ctx.Err() after the stop: %v", err)
	}
	if conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr); err == nil {
		_ = conn.Close()
		t.Error("the port is still open")
	}
}

func TestWorkResult(t *testing.T) {
	failed := errors.New("snapshot is broken")
	for name, tc := range map[string]struct {
		work Work
		stop bool
		want error
	}{
		"fails":              {work: func(context.Context, *App) error { return failed }, want: failed},
		"returns early":      {work: func(context.Context, *App) error { return nil }, want: errWorkReturned},
		"own cancel":         {work: func(context.Context, *App) error { return context.Canceled }, want: context.Canceled},
		"fails while drains": {work: func(ctx context.Context, _ *App) error { <-ctx.Done(); return failed }, stop: true, want: failed},
		"drains":             {work: func(ctx context.Context, _ *App) error { <-ctx.Done(); return nil }, stop: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, stop, result := startWork(t, tc.work)
			if tc.stop {
				stop()
			}
			if err := <-result; !errors.Is(err, tc.want) {
				t.Errorf("error %v, want %v", err, tc.want)
			}
		})
	}
}

func TestAdminServerFailureStopsWork(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	app := newApp(cfg, "tracker", NewLogger(io.Discard, "tracker"))
	canceled := false
	err = serve(t.Context(), listener, "tracker", app, func(ctx context.Context, _ *App) error {
		if err := listener.Close(); err != nil {
			return err
		}
		<-ctx.Done()
		canceled = true
		return nil
	})
	if !errors.Is(err, net.ErrClosed) || !canceled {
		t.Errorf("error %v, work canceled %v", err, canceled)
	}
}

// The stubs of the services show 503 for a moment before the port closes.
func TestProgramWithoutWorkShowsNotReadyOnStop(t *testing.T) {
	pause := make(chan time.Time)
	was := stubPause
	stubPause = func() <-chan time.Time { return pause }
	defer func() { stubPause = was }()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, "tracker", testEnv(), writer)
		_ = writer.Close()
	}()
	lines := bufio.NewScanner(reader)
	addr := startedAddr(t, lines)
	if got := status(t, addr, "/readyz"); got != http.StatusOK {
		t.Errorf("/readyz: %d", got)
	}
	cancel()
	waitLine(t, lines, "stopping")
	if got := status(t, addr, "/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz while stopping: %d", got)
	}
	pause <- time.Time{}
	waitLine(t, lines, "stopped")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Only the bare context.Canceled is a clean stop: an error that merely holds it
// also carries a failure of the draining.
func TestErrorsOfDrainingAreNotSwallowed(t *testing.T) {
	flush := errors.New("leases were not returned")
	for name, result := range map[string]func(context.Context) error{
		"wrapped": func(ctx context.Context) error { return fmt.Errorf("sync leases: %w", ctx.Err()) },
		"joined":  func(ctx context.Context) error { return errors.Join(ctx.Err(), flush) },
	} {
		t.Run(name, func(t *testing.T) {
			var returned error
			_, stop, done := startWork(t, func(ctx context.Context, _ *App) error {
				<-ctx.Done()
				returned = result(ctx)
				return returned
			})
			stop()
			if err := <-done; err == nil || !errors.Is(err, returned) {
				t.Errorf("got %v", err)
			}
		})
	}
}

// What the limiter skipped last is written when the program stops.
func TestSkippedErrorsAreWrittenOnStop(t *testing.T) {
	var log syncBuffer
	err := RunWith(t.Context(), "tracker", testEnv(), &log, func(_ context.Context, app *App) error {
		for range 1000 {
			app.Errors.Error("profile read failed")
		}
		return errors.New("done")
	})
	if err == nil {
		t.Fatal("want the error of the work")
	}
	calls := 0
	for line := range strings.Lines(log.String()) {
		var r struct {
			Msg        string `json:"msg"`
			Suppressed int    `json:"suppressed"`
			AtStop     bool   `json:"at_stop"`
		}
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		if r.Msg == "profile read failed" {
			calls += r.Suppressed
			if !r.AtStop {
				calls++
			}
		}
	}
	if calls != 1000 {
		t.Errorf("the log accounts for %d calls of 1000:\n%s", calls, log.String())
	}
}

func TestProgramSendsProfiles(t *testing.T) {
	was := profileStopGrace
	profileStopGrace = time.Minute // whatever the speed of the machine
	defer func() { profileStopGrace = was }()
	address, uploads := fakePyroscope(t, http.StatusOK)

	_, stop, done := startWork(t, func(ctx context.Context, _ *App) error {
		<-ctx.Done()
		return nil
	}, "DSP_OBS_PYROSCOPE_URL="+address)
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	all := drain(uploads)
	if len(all) == 0 || !strings.Contains(all[0].name, "service=tracker") {
		t.Errorf("uploads: %+v", all)
	}
}

// A request that lasts, such as a CPU profile, is interrupted by the stop and
// does not run into the time limit of the shutdown.
func TestStopInterruptsLongAdminRequest(t *testing.T) {
	var log syncBuffer
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, listener, "tracker", testApp(t, &log), func(ctx context.Context, _ *App) error {
			<-ctx.Done()
			return nil
		})
	}()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		"http://"+listener.Addr().String()+"/debug/pprof/profile?seconds=600", nil)
	if err != nil {
		t.Fatal(err)
	}
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		resp, err := keepAliveLess().Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
	waitCPUProfile(t)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	<-answered
	if strings.Contains(log.String(), "closing unfinished admin requests") {
		t.Errorf("the shutdown waited for the request:\n%s", log.String())
	}
}

// A process has one trace recorder, so a program must stop its own.
func TestProgramStopsItsTraceRecorder(t *testing.T) {
	_, stop, done := startWork(t, func(ctx context.Context, app *App) error {
		if err := app.EnableTrace(); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	})
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	next := testApp(t, io.Discard)
	defer next.stopTrace()
	if err := next.EnableTrace(); err != nil {
		t.Errorf("the recorder is still running: %v", err)
	}
}

// The second signal kills a program whose draining is too long.
func TestSecondSignalKills(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(testEnv(), helperEnv+"=work")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe() // stays open: the draining never ends
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close() }()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	startedAddr(t, lines)
	waitLine(t, lines, "working")
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitLine(t, lines, "stopping")

	exited := make(chan error, 1)
	go func() {
		for lines.Scan() {
			continue
		}
		exited <- cmd.Wait()
	}()
	// The program restores the default action of the signal shortly after the
	// first one, and nothing outside shows when: send it until the process dies.
	again := time.NewTicker(10 * time.Millisecond)
	defer again.Stop()
	giveUp := time.After(30 * time.Second)
	for {
		select {
		case err := <-exited:
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
				t.Errorf("exit: %v, want death by SIGTERM", err)
			}
			return
		case <-again.C:
			_ = cmd.Process.Signal(syscall.SIGTERM) // fails once it is gone
		case <-giveUp:
			_ = cmd.Process.Kill()
			t.Fatalf("the program ignores the second signal; after the kill: %v", <-exited)
		}
	}
}
