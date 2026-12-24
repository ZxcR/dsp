package obs

import (
	"bufio"
	"context"
	"errors"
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
