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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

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
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal kills the process

	code := execute(ctx, service, os.Args[1:], os.Environ(), os.Stdout, os.Stderr, migrate...)
	stop()
	os.Exit(code)
}

// execute does what the arguments ask and returns the exit code:
//
//	(none)       serve the admin address
//	healthcheck  ask /readyz of the running server
//	migrate      apply the migrations, if the service has a database
func execute(ctx context.Context, service string, args, environ []string, stdout, stderr io.Writer, migrate ...Migrate) int {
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
		err = Run(ctx, service, environ, stdout)
	}
	if err != nil {
		NewLogger(stdout, service).Error("program failed", "error", err.Error())
		return exitError
	}
	return exitOK
}

// Run loads the settings and serves the admin address until ctx is canceled.
func Run(ctx context.Context, service string, environ []string, logs io.Writer) error {
	log := NewLogger(logs, service)
	cfg, err := config.Load(environ)
	if err != nil {
		return fmt.Errorf("load settings: %w", err)
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.AdminAddr(service))
	if err != nil {
		return listenError(service, err)
	}
	return serve(ctx, listener, NewRegistry(service), log)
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

// serve owns listener. It returns after the server goroutine has stopped.
func serve(ctx context.Context, listener net.Listener, reg *prometheus.Registry, log *slog.Logger) error {
	var ready atomic.Bool
	server := &http.Server{
		Handler:           NewAdminHandler(reg, ready.Load),
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelError),
	}
	ready.Store(true) // the settings are read and the port is bound
	log.Info("started", "admin_addr", listener.Addr().String())

	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	select {
	case err := <-served:
		return fmt.Errorf("admin server: %w", err)
	case <-ctx.Done():
	}

	ready.Store(false)
	log.Info("stopping")
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Warn("closing unfinished admin requests", "error", err.Error())
		if err := server.Close(); err != nil {
			return fmt.Errorf("close admin server: %w", err)
		}
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("admin server: %w", err)
	}
	log.Info("stopped")
	return nil
}
