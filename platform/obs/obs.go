// Package obs holds what every program exposes about itself: JSON logs,
// Prometheus metrics, pprof, the trace recorder, the profiles sent to Pyroscope
// and the health checks on the admin address. It also starts and stops the
// program around its work.
package obs

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"runtime"
	"runtime/debug"

	profiles "github.com/grafana/pyroscope-go/http/pprof"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Version is set at build time: -ldflags "-X dsp-lab/platform/obs.Version=...".
var Version string

func version() string {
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

// NewLogger returns the JSON logger of a service.
func NewLogger(w io.Writer, service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, nil)).With("service", service, "version", version())
}

// NewRegistry returns a registry with build_info and the Go runtime and process
// metrics.
func NewRegistry(service string) *prometheus.Registry {
	buildInfo := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "build_info",
		Help: "Always 1; the labels describe the running build.",
	}, []string{"service", "version", "goversion"})
	buildInfo.WithLabelValues(service, version(), runtime.Version()).Set(1)

	reg := prometheus.NewRegistry()
	reg.MustRegister(buildInfo, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// NewAdminHandler serves /healthz, /readyz, /metrics and /debug/pprof/.
// /healthz only says that the process answers: it must not depend on anything
// external. /readyz follows ready.
func NewAdminHandler(reg prometheus.Gatherer, ready func() bool) http.Handler {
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
	// The profiler that feeds Pyroscope keeps the CPU profile of the runtime
	// busy, and pprof.Profile would fail. This handler makes it step aside.
	mux.HandleFunc("/debug/pprof/profile", profiles.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
