package obs

import (
	"fmt"
	"net/http"
	"runtime/trace"
	"time"
)

// TracePath is the path of the admin server that gives the last seconds of the
// execution trace, for "go tool trace".
const TracePath = "/debug/flightrecorder"

const (
	traceMinAge = 5 * time.Second
	// traceMaxBytes is the size of the window the recorder aims at. The runtime
	// takes it as a hint: neither the memory nor a snapshot is strictly bounded
	// by it. It wins over traceMinAge: under a very high load the window is
	// shorter.
	traceMaxBytes = 64 << 20
)

type flightRecorder = trace.FlightRecorder

// EnableTrace starts recording the execution trace in memory. Without it
// TracePath answers 404. A process has one recorder; it stops with the program.
func (a *App) EnableTrace() error {
	a.traceMu.Lock()
	defer a.traceMu.Unlock()
	if a.recorder != nil {
		return nil
	}
	recorder := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: traceMinAge, MaxBytes: traceMaxBytes})
	if err := recorder.Start(); err != nil {
		return fmt.Errorf("start the trace recorder: %w", err)
	}
	a.recorder = recorder
	return nil
}

func (a *App) stopTrace() {
	a.traceMu.Lock()
	defer a.traceMu.Unlock()
	if a.recorder != nil {
		a.recorder.Stop()
		a.recorder = nil
	}
}

func (a *App) serveTrace(w http.ResponseWriter, r *http.Request) {
	a.traceMu.RLock()
	defer a.traceMu.RUnlock()
	if a.recorder == nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="trace.out"`)
	// Only one snapshot can be taken at a time; the recorder refuses the
	// second one before it writes anything.
	if n, err := a.recorder.WriteTo(w); err != nil && n == 0 {
		w.Header().Del("Content-Disposition")
		http.Error(w, "the trace is being read by another request", http.StatusServiceUnavailable)
	}
}
