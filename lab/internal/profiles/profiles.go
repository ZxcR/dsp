// Package profiles sends the CPU and heap profiles of lab exchange to Pyroscope
// (TZ 8). The label run_id follows the runs of the process: the labels of the
// library are fixed at its start, so it is started anew for each.
package profiles

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/grafana/pyroscope-go"
)

const (
	service = "lab"
	period  = 15 * time.Second // one upload of each profile
	timeout = 5 * time.Second  // of one request to Pyroscope
)

// stopGrace is how long the last uploads may take when the label changes or the
// program ends. A variable so that a test does not depend on the speed of the
// machine.
var stopGrace = 2 * time.Second

// Sender works in a goroutine of its own: no caller ever waits for Pyroscope. A
// nil Sender does nothing.
type Sender struct {
	url, version string
	log          *slog.Logger
	now          func() time.Time

	mu   sync.Mutex // of next
	next chan string
	quit chan struct{}
	done chan struct{}

	errors sync.Mutex // of last
	last   time.Time  // of the last logged failure
}

// Start sends profiles to url until Close, with the run_id if there is one. It
// is nil without an address.
func Start(url, version, runID string, log *slog.Logger, now func() time.Time) *Sender {
	if url == "" {
		return nil
	}
	s := &Sender{
		url: url, version: version, log: log, now: now,
		next: make(chan string, 1), quit: make(chan struct{}), done: make(chan struct{}),
	}
	go s.work(runID)
	return s
}

// Run changes the label to that of the run, "" outside a run. Of the changes
// that were not yet made only the last one counts.
func (s *Sender) Run(runID string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.next:
	default:
	}
	s.next <- runID
}

// Close sends what is left and ends.
func (s *Sender) Close() {
	if s == nil {
		return
	}
	close(s.quit)
	<-s.done
}

func (s *Sender) work(runID string) {
	defer close(s.done)
	stop := s.profile(runID)
	for {
		select {
		case id := <-s.next:
			if id != runID {
				stop()
				runID, stop = id, s.profile(id)
			}
		case <-s.quit:
			// A change that waits was asked before the end.
			select {
			case id := <-s.next:
				if id != runID {
					stop()
					stop = s.profile(id)
				}
			default:
			}
			stop()
			return
		}
	}
}

// profile starts the library with the labels of a run; stop sends the rest.
//
// The first heap profile of a new session holds all that was allocated since the
// start of the process, the past runs included. It is taken at once and thrown
// away: the next ones hold the difference to it. The garbage collections make
// the heap profile of the runtime complete at both ends; they are between runs,
// not in a measurement.
func (s *Sender) profile(runID string) (stop func()) {
	tags := map[string]string{"service": service, "version": s.version}
	if runID != "" {
		tags["run_id"] = runID
	}
	ctx, cancel := context.WithCancel(context.Background())
	requests := &client{ctx: ctx, http: &http.Client{
		Timeout:       timeout,
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	requests.discard.Store(true)
	profiler, err := pyroscope.Start(pyroscope.Config{
		ApplicationName: service,
		Tags:            tags,
		ServerAddress:   s.url,
		UploadRate:      period,
		// A garbage collection forced for a heap profile every period would
		// be in the latency that is measured.
		DisableGCRuns: true,
		ProfileTypes:  pyroscope.DefaultProfileTypes, // CPU and heap
		Logger:        logger{s},
		HTTPClient:    requests,
	})
	if err != nil {
		cancel()
		s.failed("cannot start the profiler") // the error may quote the address
		return func() {}
	}
	runtime.GC()
	profiler.Flush(true) // the baseline
	requests.discard.Store(false)
	return func() {
		runtime.GC()
		timer := time.AfterFunc(stopGrace, cancel)
		defer timer.Stop()
		defer cancel()
		profiler.Flush(true) // the library drops what is queued when it stops
		_ = profiler.Stop()  // always nil
	}
}

// failed logs at most one failure a second.
func (s *Sender) failed(problem string) {
	s.errors.Lock()
	defer s.errors.Unlock()
	if at := s.now(); s.last.IsZero() || at.Sub(s.last) >= time.Second {
		s.last = at
		s.log.Error("sending profiles failed", "problem", problem)
	}
}

// client lets a stop abort the requests, as the library passes no context, and
// turns an answer that is not 200 into an error without its body.
type client struct {
	ctx  context.Context
	http *http.Client
	// discard: the requests are taken for sent and go nowhere.
	discard atomic.Bool
}

type statusError int

func (e statusError) Error() string { return fmt.Sprintf("the server answered %d", int(e)) }

func (c *client) Do(req *http.Request) (*http.Response, error) {
	if c.discard.Load() {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}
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

// logger keeps the errors of the library and drops the rest.
type logger struct{ s *Sender }

func (logger) Infof(string, ...any)  {}
func (logger) Debugf(string, ...any) {}

// Errorf logs the constant part of the message and a known reason: the errors
// themselves quote the address, which may hold a password.
func (l logger) Errorf(format string, args ...any) {
	what, _, _ := strings.Cut(format, "%")
	what = strings.TrimRight(what, ": ")
	for _, arg := range args {
		err, ok := arg.(error)
		if !ok {
			continue
		}
		var status statusError
		var errno syscall.Errno
		switch {
		case errors.As(err, &status):
			what += ": " + status.Error()
		case errors.As(err, &errno):
			what += ": " + errno.Error()
		}
	}
	l.s.failed(what)
}
