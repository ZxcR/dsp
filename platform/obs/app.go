package obs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"dsp-lab/platform/config"
)

// App is what a program with its own work is given.
type App struct {
	Config  *config.Config
	Log     *slog.Logger
	Metrics *prometheus.Registry // served on /metrics
	// Errors logs errors that may repeat, such as those of a request.
	Errors *Throttle

	ready    atomic.Bool
	stopping atomic.Bool
	traceMu  sync.RWMutex
	recorder *flightRecorder
}

// Work is the work of a program. It runs until ctx is canceled, by SIGTERM or
// SIGINT, then finishes what it has started and returns. While it runs, and so
// while it drains, the admin server answers and /readyz says 503. Returning
// before ctx is canceled stops the program with an error.
//
// ctx is already canceled when draining begins: calls that drain need a context
// of their own, for example context.WithTimeout(context.WithoutCancel(ctx), d).
// Nothing here bounds the draining. After the stop, returning exactly
// context.Canceled is a success; any other error, also one that wraps it, is a
// failure.
type Work func(ctx context.Context, app *App) error

var errWorkReturned = errors.New("the program stopped before it was asked to")

func newApp(cfg *config.Config, service string, log *slog.Logger) *App {
	return &App{Config: cfg, Log: log, Metrics: NewRegistry(service), Errors: NewThrottle(log)}
}

// SetReady sets the answer of /readyz. A program is not ready until it says so,
// and once it is stopping /readyz says 503 whatever is set.
func (a *App) SetReady(ready bool) { a.ready.Store(ready) }

func (a *App) isReady() bool { return a.ready.Load() && !a.stopping.Load() }

func (a *App) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", NewAdminHandler(a.Metrics, a.isReady))
	mux.HandleFunc("GET "+TracePath, a.serveTrace)
	return mux
}

// stubPause is how long a program without work shows 503 before it closes the
// admin port. A variable so that a test can hold the program there.
var stubPause = func() <-chan time.Time { return time.After(time.Second) }

// idle is the work of a program that has none yet.
func idle(ctx context.Context, _ *App) error {
	<-ctx.Done()
	<-stubPause()
	return nil
}

// MainWith is Main for a program with its own work.
func MainWith(service string, work Work, migrate ...Migrate) {
	runMain(service, work, migrate)
}

// RunWith loads the settings, serves the admin address and runs work until ctx
// is canceled and work has returned.
func RunWith(ctx context.Context, service string, environ []string, logs io.Writer, work Work) error {
	return run(ctx, service, environ, logs, work)
}
