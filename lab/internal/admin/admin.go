// Package admin is the admin server of lab: health checks, Prometheus metrics
// and pprof. lab keeps its own copy of what platform/obs gives the services,
// because it shares no code with the system it checks.
package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Service is the name lab reports in logs and metrics.
const Service = "lab"

// AddrSetting is the variable that sets the address of the admin server.
const AddrSetting = "DSP_LAB_ADMIN_ADDR"

const (
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 5 * time.Second
	// drainDelay is how long a stopping server still answers, with /readyz at
	// 503. Shutdown alone closes the port at once, so no probe would see it.
	drainDelay = time.Second
)

// Version is set at build time:
// -ldflags "-X dsp-lab/lab/internal/admin.Version=...".
var Version string

// BuildVersion is Version, else the commit the binary was built from, else "dev".
func BuildVersion() string {
	if Version != "" {
		return Version
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value
			}
		}
	}
	return "dev"
}

// Extension is what a mode of lab adds to the admin address.
type Extension struct {
	Metrics func(prometheus.Registerer)
	Routes  func(*http.ServeMux)
}

// Run serves the admin address until ctx is canceled, then answers for
// drainDelay more. It returns after the server goroutine has stopped.
func Run(ctx context.Context, addr string, log *slog.Logger, extensions ...Extension) error {
	return serve(ctx, addr, log, func() { <-time.After(drainDelay) }, extensions...)
}

// serve is Run with the wait between "not ready" and the shutdown passed in.
func serve(ctx context.Context, addr string, log *slog.Logger, drain func(), extensions ...Extension) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		// The error of net quotes the address, so it is not wrapped.
		return fmt.Errorf("listen on admin address (%s): %s", AddrSetting, listenReason(err))
	}

	var ready atomic.Bool
	registry := newRegistry()
	mux := handler(registry, ready.Load)
	for _, e := range extensions {
		if e.Metrics != nil {
			e.Metrics(registry)
		}
		if e.Routes != nil {
			e.Routes(mux)
		}
	}
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelError),
	}
	ready.Store(true) // the port is bound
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
	drain()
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

// listenReason says why Listen failed without quoting the address.
func listenReason(err error) string {
	var (
		addrErr *net.AddrError
		dnsErr  *net.DNSError
		errno   syscall.Errno
	)
	switch {
	case errors.Is(err, syscall.EADDRINUSE):
		return "port is already in use"
	case errors.As(err, &addrErr), errors.As(err, &dnsErr):
		return "invalid address: want host:port with a known host and a port up to 65535"
	case errors.As(err, &errno):
		return errno.Error()
	default:
		return "cannot listen on this address"
	}
}

// newRegistry returns a registry with build_info and the Go runtime and process
// metrics.
func newRegistry() *prometheus.Registry {
	buildInfo := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "build_info",
		Help: "Always 1; the labels describe the running build.",
	}, []string{"service", "version", "goversion"})
	buildInfo.WithLabelValues(Service, BuildVersion(), runtime.Version()).Set(1)

	reg := prometheus.NewRegistry()
	reg.MustRegister(buildInfo, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// handler serves /healthz, /readyz, /metrics and /debug/pprof/. /healthz only
// says that the process answers, /readyz follows ready.
func handler(reg prometheus.Gatherer, ready func() bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
