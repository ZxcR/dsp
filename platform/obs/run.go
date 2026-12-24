package obs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dsp-lab/platform/config"
)

var errBadAddress = errors.New("invalid address")

const (
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 5 * time.Second
)

// Exit codes of a program.
const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

// Migrate applies the database migrations of a service.
type Migrate func(ctx context.Context, cfg *config.Config, log *slog.Logger) error

// Main runs a program that has no work of its own yet and exits the process.
// SIGTERM and SIGINT stop it with code 0. A service with a database passes its
// migrate; see execute for the arguments.
func Main(service string, migrate ...Migrate) {
	runMain(service, nil, migrate)
}

// runMain is Main and MainWith. A nil work is that of a program without any.
func runMain(service string, work Work, migrate []Migrate) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal kills the process

	code := execute(ctx, service, work, os.Args[1:], os.Environ(), os.Stdout, os.Stderr, migrate...)
	stop()
	os.Exit(code)
}

// execute does what the arguments ask and returns the exit code:
//
//	(none)       run the program
//	healthcheck  ask /readyz of the running server
//	migrate      apply the migrations, if the service has a database
func execute(ctx context.Context, service string, work Work, args, environ []string, stdout, stderr io.Writer, migrate ...Migrate) int {
	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	known := command == "healthcheck" || (command == "migrate" && len(migrate) > 0)
	if len(args) > 1 || (len(args) == 1 && !known) {
		want := "nothing or healthcheck"
		if len(migrate) > 0 {
			want = "nothing, healthcheck or migrate"
		}
		_, _ = fmt.Fprintf(stderr, "%s: unknown argument %q: want %s\n", service, args[len(args)-1], want)
		return exitUsage
	}

	var err error
	switch command {
	case "healthcheck":
		// Compose runs it every few seconds, so it prints only a failure.
		cfg, err := config.Load(environ)
		if err == nil {
			err = check(ctx, cfg.AdminAddr(service))
		}
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "%s: unhealthy: %v\n", service, err)
			return exitError
		}
		return exitOK
	case "migrate":
		var cfg *config.Config
		if cfg, err = config.Load(environ); err == nil {
			err = migrate[0](ctx, cfg, NewLogger(stdout, service))
		} else {
			err = fmt.Errorf("load settings: %w", err)
		}
	default:
		err = run(ctx, service, environ, stdout, work)
	}
	if err != nil {
		NewLogger(stdout, service).Error("program failed", "error", err.Error())
		return exitError
	}
	return exitOK
}

// Run is RunWith for a program without work of its own: it is ready as soon as
// it serves the admin address.
func Run(ctx context.Context, service string, environ []string, logs io.Writer) error {
	return run(ctx, service, environ, logs, nil)
}

func run(ctx context.Context, service string, environ []string, logs io.Writer, work Work) error {
	log := NewLogger(logs, service)
	cfg, err := config.Load(environ)
	if err != nil {
		return fmt.Errorf("load settings: %w", err)
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.AdminAddr(service))
	if err != nil {
		return listenError(service, err)
	}
	app := newApp(cfg, service, log)
	if work == nil {
		app.SetReady(true) // the settings are read and the port is bound
		work = idle
	}
	return serve(ctx, listener, service, app, work)
}

// listenError names the setting and the reason. The error of the net package
// quotes the address, and a secret may have been put there by mistake, so it is
// not wrapped.
func listenError(service string, err error) error {
	reason := errBadAddress
	for _, known := range []error{syscall.EADDRINUSE, syscall.EACCES, syscall.EADDRNOTAVAIL} {
		if errors.Is(err, known) {
			reason = known // an errno text carries no value
		}
	}
	return fmt.Errorf("cannot listen on %s.admin_addr (bidder.admin_addr if it is not set): %w", service, reason)
}

// serve owns listener. It runs work beside the admin server and returns after
// both and everything it started have stopped.
func serve(ctx context.Context, listener net.Listener, service string, app *App, work Work) error {
	// Canceled before the shutdown, so that a long profile or trace request
	// does not hold it.
	requests, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()
	server := &http.Server{
		Handler:           app.handler(),
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(app.Log.Handler(), slog.LevelError),
		BaseContext:       func(net.Listener) context.Context { return requests },
	}
	app.Log.Info("started", "admin_addr", listener.Addr().String())

	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	stopProfiles := startProfiles(app, service, profilePeriod)

	// The work is canceled only after /readyz has been turned off.
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	done := make(chan error, 1)
	go func() { done <- work(workCtx, app) }()

	var serverErr, workErr error
	finished := false
	select {
	case workErr = <-done:
		finished = true
		if workErr == nil && ctx.Err() == nil {
			workErr = errWorkReturned
		}
	case err := <-served:
		serverErr = fmt.Errorf("admin server: %w", err)
		served = nil
	case <-ctx.Done():
	}
	app.stopping.Store(true)
	if !finished {
		if serverErr == nil {
			app.Log.Info("stopping")
		}
		cancelWork()
		for !finished {
			select {
			case workErr = <-done:
				finished = true
			case err := <-served: // it died while the work was draining
				serverErr = fmt.Errorf("admin server: %w", err)
				served = nil
			}
		}
		// Only the bare error: one that wraps or joins it also carries a
		// failure of the draining.
		if workErr == context.Canceled {
			workErr = nil
		}
	}

	cancelRequests()
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		app.Log.Warn("closing unfinished admin requests", "error", err.Error())
		if err := server.Close(); err != nil {
			serverErr = errors.Join(serverErr, fmt.Errorf("close admin server: %w", err))
		}
	}
	if serverErr == nil && served != nil {
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			serverErr = fmt.Errorf("admin server: %w", err)
		}
	}
	// After the server: a CPU profile request would block the profiler.
	stopProfiles()
	app.stopTrace()
	app.Errors.Flush()

	if err := errors.Join(workErr, serverErr); err != nil {
		return err
	}
	app.Log.Info("stopped")
	return nil
}
