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

// Main runs a program that has no work of its own yet and exits the process.
// SIGTERM and SIGINT stop it with code 0.
func Main(service string) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal kills the process

	if err := Run(ctx, service, os.Environ(), os.Stdout); err != nil {
		NewLogger(os.Stdout, service).Error("program failed", "error", err.Error())
		os.Exit(1)
	}
	stop()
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
