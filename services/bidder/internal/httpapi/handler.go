// Package httpapi is the HTTP side of the bidder (TZ 6.1): it admits a request,
// reads and parses its body, asks the engine and writes the answer. Nothing here
// locks, logs or looks up a label per request.
package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/engine"
	"dsp-lab/services/bidder/internal/metrics"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/profile"
)

// Path is the start of the path of a bid request: POST /openrtb/<exchange>.
const Path = "/openrtb/"

// Engine decides on the bids; *engine.Engine is one.
type Engine interface {
	Handle(ctx context.Context, req *engine.Request, fetch engine.ProfileFetcher) (*engine.Result, error)
}

// Options of a handler. All but the last two are required.
type Options struct {
	Now       func() time.Time // technical time
	Engine    Engine
	Gate      *admission.Gate
	Metrics   *metrics.Metrics
	Errors    *obs.Throttle
	Exchanges []config.Exchange
	MaxImps   int // bidder.max_imps

	TmaxDefault, NetworkReserve, SafetyReserve time.Duration

	// The delay for experiments: of a share of the admitted requests, before
	// the answer is sent (bidder.debug_delay_ms and debug_delay_share).
	Delay      time.Duration
	DelayShare float64
}

type exchange struct {
	name  string
	parse openrtb.Exchange
	gate  admission.Exchange
	count *metrics.Exchange
}

// Handler serves the bid requests. It is safe for concurrent use.
type Handler struct {
	o         Options
	exchanges map[string]*exchange
	unknown   *metrics.Exchange
	draining  atomic.Bool
}

// New makes a handler of the exchanges.
func New(o Options) *Handler {
	h := &Handler{o: o, exchanges: map[string]*exchange{}, unknown: o.Metrics.Exchange(metrics.UnknownExchange)}
	now := o.Now()
	for _, e := range o.Exchanges {
		h.exchanges[e.Name] = &exchange{
			name: e.Name,
			parse: openrtb.Exchange{
				Number: e.ID, Currency: e.Currency,
				DefaultAuctionType: uint8(e.DefaultAuctionType), SendsBurl: e.SendsBurl,
			},
			gate:  admission.Exchange{Enabled: e.Enabled, Limit: admission.NewLimiter(now, e.QPSLimit)},
			count: o.Metrics.Exchange(e.Name),
		}
	}
	return h
}

// Drain makes every answer from now on close its connection, so that the
// exchange connects to another instance.
func (h *Handler) Drain() { h.draining.Store(true) }

// outcome is what a request is answered with.
type outcome struct {
	status int
	body   []byte
	reason openrtb.Reason // without bids
}

func noBid(reason openrtb.Reason) outcome {
	return outcome{status: http.StatusNoContent, reason: reason}
}

var badRequest = outcome{status: http.StatusBadRequest, reason: metrics.BadRequest}

// ServeHTTP implements http.Handler. It never answers with a 5xx status.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := h.o.Now()
	// Bounds the reading of the body, also of one that net/http reads on its
	// own after a refusal: the exchange has given up by then. A connection
	// without deadlines, as of a test recorder, has nothing to bound.
	_ = http.NewResponseController(w).SetReadDeadline(now.Add(h.o.TmaxDefault))

	name, ok := strings.CutPrefix(r.URL.Path, Path)
	// Another path or method is not a bid request and is not counted as one.
	switch {
	case !ok || name == "" || strings.Contains(name, "/"):
		w.WriteHeader(http.StatusNotFound)
		return
	case r.Method != http.MethodPost:
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	waited, known := admission.Waited(r.Context())
	// The first byte of the request came when its data reached the kernel.
	received := now.Add(-waited)
	if h.draining.Load() {
		w.Header().Set("Connection", "close")
	}

	ex := h.exchanges[name]
	count := h.unknown
	if ex != nil {
		count = ex.count
	}
	count.Requests.Inc()
	if known {
		h.o.Metrics.Queue.Observe(waited.Seconds())
	} else {
		h.o.Metrics.QueueUnknown.Inc()
	}

	out := h.serve(r, ex, now, received, waited)

	// Counted before the answer goes out.
	if out.status == http.StatusOK {
		count.Bids.Inc()
	} else {
		count.NoBid(out.reason)
	}
	h.o.Metrics.Total.Observe(h.o.Now().Sub(received).Seconds())
	write(w, out)
}

var jsonType = []string{"application/json"}

func write(w http.ResponseWriter, out outcome) {
	if out.status == http.StatusOK {
		w.Header()["Content-Type"] = jsonType
	}
	w.WriteHeader(out.status)
	if out.body != nil {
		// The exchange has gone: there is no one to tell.
		_, _ = w.Write(out.body)
	}
}

// serve admits the request and works it out. A panic of one request makes a 204
// and nothing else.
func (h *Handler) serve(r *http.Request, ex *exchange, now, received time.Time, waited time.Duration) (out outcome) {
	var gate *admission.Exchange
	if ex != nil {
		gate = &ex.gate
	}
	if reason := h.o.Gate.Admit(gate, waited, now); reason != "" {
		return noBid(reason)
	}
	defer h.o.Gate.Done()
	defer func() {
		if p := recover(); p != nil {
			h.o.Metrics.Panics.Inc()
			h.logPanic(p)
			// The closed list has no reason for a fault of the program:
			// bidder_panics_total tells these apart.
			out = noBid(engine.NoCandidates)
		}
	}()

	out, deadline := h.decide(r.Context(), ex, r.Body, r.Header.Get("Content-Encoding"), r.ContentLength, received, h.o.Metrics)
	h.delay(r.Context())
	// The deadline is checked last, before the answer is sent (I4).
	if out.status == http.StatusOK && !h.o.Now().Before(deadline) {
		return noBid(engine.Deadline)
	}
	return out
}

// decide reads and parses the body and asks the engine. m is nil for the
// warm-up, which leaves no trace in the metrics of the requests.
func (h *Handler) decide(ctx context.Context, ex *exchange, body io.Reader, encoding string, length int64,
	received time.Time, m *metrics.Metrics,
) (out outcome, deadline time.Time) {
	start := h.o.Now()
	if length > MaxBodyBytes {
		return badRequest, deadline
	}
	buf := pool.Get().(*buffers)
	defer putBuffers(buf)
	data, err := buf.read(body, encoding)
	if err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return noBid(engine.Deadline), deadline
		}
		return badRequest, deadline
	}
	req, err := openrtb.Parse(data, ex.parse, h.o.MaxImps)
	if err != nil {
		return badRequest, deadline
	}
	if m != nil {
		m.Parse.Observe(h.o.Now().Sub(start).Seconds())
	}

	tmax := h.o.TmaxDefault
	// Compared in milliseconds, so that a huge tmax does not overflow.
	if req.TMaxMS > 0 && req.TMaxMS < tmax.Milliseconds() {
		tmax = time.Duration(req.TMaxMS) * time.Millisecond
	}
	deadline = received.Add(tmax - h.o.NetworkReserve - h.o.SafetyReserve)

	res, err := h.o.Engine.Handle(ctx, &engine.Request{OpenRTB: req, Deadline: deadline}, profile.Stub{})
	if err != nil {
		h.o.Errors.Error("engine failed", "error", err.Error())
		if m != nil {
			m.EngineErrors.Inc()
		}
		return noBid(engine.NoCandidates), deadline
	}
	if m != nil {
		m.Result(res)
	}
	if len(res.Bids) == 0 {
		return noBid(res.Reason), deadline
	}
	return outcome{status: http.StatusOK, body: res.Body}, deadline
}

// delay waits without using a processor.
func (h *Handler) delay(ctx context.Context) {
	if h.o.Delay <= 0 || rand.Float64() >= h.o.DelayShare {
		return
	}
	timer := time.NewTimer(h.o.Delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// logPanic records where the panic happened. Neither its value nor the arguments
// of the calls are written: they may hold the number of a user or a token (I9).
func (h *Handler) logPanic(p any) {
	var pcs [32]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs[:])])
	var stack strings.Builder
	for {
		f, more := frames.Next()
		_, _ = fmt.Fprintf(&stack, "%s %s:%d\n", f.Function, f.File, f.Line)
		if !more {
			break
		}
	}
	h.o.Errors.Error("request panicked", "type", fmt.Sprintf("%T", p), "stack", stack.String())
}

// Warm answers one request of the warm-up: the same code as for an exchange,
// with no admission, no delay, no metrics and nothing sent. The answer is the
// status. A name of no exchange answers 204.
func (h *Handler) Warm(ctx context.Context, name string, body io.Reader, encoding string) (status int) {
	defer func() {
		if p := recover(); p != nil {
			h.logPanic(p)
			status = http.StatusNoContent
		}
	}()
	ex := h.exchanges[name]
	if ex == nil {
		return http.StatusNoContent
	}
	out, _ := h.decide(ctx, ex, body, encoding, -1, h.o.Now(), nil)
	return out.status
}
