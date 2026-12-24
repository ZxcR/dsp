package obs

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"syscall"
	"time"

	"github.com/grafana/pyroscope-go"
)

const (
	profilePeriod  = 15 * time.Second // one upload of each profile
	profileTimeout = 5 * time.Second  // of one request to Pyroscope
)

// profileStopGrace is how long the last uploads may take when the program
// stops. A variable so that a test does not depend on the speed of the machine.
var profileStopGrace = 2 * time.Second

// startProfiles sends CPU and memory profiles to app.Config.Obs.PyroscopeURL
// until stop is called. Without the address it does nothing. No failure of
// Pyroscope reaches the program: it is only logged.
func startProfiles(app *App, service string, period time.Duration) (stop func()) {
	url := app.Config.Obs.PyroscopeURL
	if url == "" {
		return func() {}
	}
	tags := map[string]string{"service": service, "version": version()}
	if runID := app.Config.Lab.RunID; runID != "" {
		tags["run_id"] = runID
	}
	ctx, cancel := context.WithCancel(context.Background())
	client := &profileClient{ctx: ctx, http: &http.Client{
		Timeout:       profileTimeout,
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	profiler, err := pyroscope.Start(pyroscope.Config{
		ApplicationName: service,
		Tags:            tags,
		ServerAddress:   url,
		UploadRate:      period,
		// The library would force a garbage collection before a heap profile
		// if there was none during the period, which changes what is measured.
		DisableGCRuns: true,
		ProfileTypes:  pyroscope.DefaultProfileTypes, // CPU and heap
		Logger:        profileLogger{app.Errors},
		HTTPClient:    client,
	})
	if err != nil {
		cancel()
		app.Log.Error("cannot start sending profiles to obs.pyroscope_url") // the error may quote the address
		return func() {}
	}
	return func() {
		timer := time.AfterFunc(profileStopGrace, cancel)
		defer timer.Stop()
		defer cancel()
		profiler.Flush(true) // the library drops what is queued when it stops
		_ = profiler.Stop()  // always nil
	}
}

// profileClient ties the requests to a context, so that stopping can abort
// them, and turns an answer that is not 200 into an error without its body.
type profileClient struct {
	ctx  context.Context // the library passes none
	http *http.Client
}

type statusError int

func (e statusError) Error() string { return fmt.Sprintf("the server answered %d", int(e)) }

func (c *profileClient) Do(req *http.Request) (*http.Response, error) {
	resp, err := c.http.Do(req.WithContext(c.ctx))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, statusError(resp.StatusCode)
	}
	return resp, nil
}

// profileLogger keeps the errors of the library and drops the rest.
type profileLogger struct{ errors *Throttle }

func (profileLogger) Infof(string, ...any)  {}
func (profileLogger) Debugf(string, ...any) {}

func (l profileLogger) Errorf(format string, args ...any) {
	l.errors.Error("sending profiles to obs.pyroscope_url failed", "problem", profileProblem(format, args))
}

// profileProblem describes a failure by the constant part of the message of the
// library and a known reason. The errors themselves quote the address.
func profileProblem(format string, args []any) string {
	what, _, _ := strings.Cut(format, "%")
	what = strings.TrimRight(what, ": ")
	for _, arg := range args {
		err, ok := arg.(error)
		if !ok {
			continue
		}
		var status statusError
		var errno syscall.Errno
		var dns *net.DNSError
		var timeout net.Error
		switch {
		case errors.As(err, &status):
			return what + ": " + status.Error()
		case errors.As(err, &errno):
			return what + ": " + errno.Error()
		case errors.As(err, &dns):
			return what + ": unknown host"
		case errors.As(err, &timeout) && timeout.Timeout():
			return what + ": timeout"
		}
	}
	return what
}
