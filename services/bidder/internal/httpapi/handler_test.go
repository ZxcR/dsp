package httpapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/engine"
	"dsp-lab/services/bidder/internal/metrics"
	"dsp-lab/services/bidder/internal/openrtb"
)

func TestBid(t *testing.T) {
	for name, send := range map[string]func(h *harness) *bytes.Buffer{
		"plain": func(h *harness) *bytes.Buffer { return h.post("lab-main", goodBody).Body },
		"gzip": func(h *harness) *bytes.Buffer {
			w := h.do(http.MethodPost, Path+"lab-main", bytes.NewReader(gzipped([]byte(goodBody))), "Content-Encoding", "gzip")
			return w.Body
		},
		"identity, unknown length": func(h *harness) *bytes.Buffer {
			return h.do(http.MethodPost, Path+"lab-main", iotest.OneByteReader(strings.NewReader(goodBody)),
				"Content-Encoding", "identity").Body
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			body := send(h)
			var res struct {
				ID      string
				SeatBid []struct{ Bid []struct{ ImpID string } }
			}
			if err := json.Unmarshal(body.Bytes(), &res); err != nil {
				t.Fatal(err, body)
			}
			if res.ID != "r1" || len(res.SeatBid) != 1 || res.SeatBid[0].Bid[0].ImpID != "1" {
				t.Fatal(body)
			}
			if h.value("bidder_bids_total", "exchange", "lab-main") != 1 || h.value("bidder_requests_total") != 1 ||
				h.value("bidder_nobid_total") != 0 || h.gate.Inflight() != 0 {
				t.Fatal("counters")
			}
			for _, stage := range []string{"parse", "index", "filter", "model", "price", "total"} {
				if h.value("bidder_engine_seconds", "stage", stage) != 1 {
					t.Error("no observation of", stage)
				}
			}
			if h.value("bidder_candidates", "step", "priced") != 1 || h.value("bidder_profile_total", "result", "ok") != 1 {
				t.Error("candidates or profile not recorded")
			}
		})
	}
}

// The table of answers of TZ 6.1, with what is counted.
func TestAnswers(t *testing.T) {
	post := func(body string) func(h *harness) int {
		return func(h *harness) int { return h.post("lab-main", body).Code }
	}
	raw := func(body []byte, header ...string) func(h *harness) int {
		return func(h *harness) int {
			return h.do(http.MethodPost, Path+"lab-main", bytes.NewReader(body), header...).Code
		}
	}
	to := func(exchange string) func(h *harness) int {
		return func(h *harness) int { return h.post(exchange, goodBody).Code }
	}
	whole := gzipped([]byte(goodBody))
	corrupt := bytes.Clone(whole)
	corrupt[len(corrupt)-5] ^= 1 // the checksum
	// The same request, made longer by an unknown field.
	padded := func(size int) []byte {
		body := strings.Replace(goodBody, `{"id"`, `{"pad":"","id"`, 1)
		return []byte(strings.Replace(body, `"pad":""`, `"pad":"`+strings.Repeat("a", size-len(body))+`"`, 1))
	}
	gz := []string{"Content-Encoding", "gzip"}

	for _, c := range []struct {
		name   string
		send   func(h *harness) int
		status int
		reason openrtb.Reason // empty for bids
		label  string         // of the exchange
	}{
		{"bid", post(goodBody), 200, "", "lab-main"},
		{"no size", post(`{"id":"r","imp":[{"id":"1","banner":{}}]}`), 204, openrtb.NoSize, "lab-main"},
		{"not a banner", post(`{"id":"r","imp":[{"id":"1"}]}`), 204, openrtb.UnsupportedImp, "lab-main"},
		{"nothing of the size", post(`{"id":"r","imp":[{"id":"1","banner":{"w":1,"h":1}}]}`), 204, engine.NoCandidates, "lab-main"},
		{"floor above the cap", post(`{"id":"r","imp":[{"id":"1","bidfloor":1000,"banner":{"w":300,"h":250}}]}`), 204, engine.FilteredFloor, "lab-main"},
		{"floor above the value", post(`{"id":"r","imp":[{"id":"1","bidfloor":150,"banner":{"w":300,"h":250}}]}`), 204, engine.LowValue, "lab-main"},
		{"not JSON", post(`{`), 400, metrics.BadRequest, "lab-main"},
		{"empty", post(``), 400, metrics.BadRequest, "lab-main"},
		{"no id", post(`{"imp":[{"id":"1"}]}`), 400, metrics.BadRequest, "lab-main"},
		{"no imp", post(`{"id":"r"}`), 400, metrics.BadRequest, "lab-main"},
		{"bad gzip", raw([]byte("not gzip at all"), gz...), 400, metrics.BadRequest, "lab-main"},
		{"truncated gzip", raw(whole[:len(whole)-9], gz...), 400, metrics.BadRequest, "lab-main"},
		{"wrong checksum", raw(corrupt, gz...), 400, metrics.BadRequest, "lab-main"},
		{"garbage after gzip", raw(append(bytes.Clone(whole), "junk junk junk"...), gz...), 400, metrics.BadRequest, "lab-main"},
		{"unknown encoding", raw([]byte(goodBody), "Content-Encoding", "br"), 400, metrics.BadRequest, "lab-main"},
		{"body at the limit", raw(padded(MaxBodyBytes)), 200, "", "lab-main"},
		{"body over the limit", raw(padded(MaxBodyBytes + 1)), 400, metrics.BadRequest, "lab-main"},
		{"gzip at the limit", raw(gzipped(padded(MaxBodyBytes)), gz...), 200, "", "lab-main"},
		{"gzip over the limit", raw(gzipped(padded(MaxBodyBytes+1)), gz...), 400, metrics.BadRequest, "lab-main"},
		{"gzip bomb", raw(gzipped(make([]byte, 64<<20)), gz...), 400, metrics.BadRequest, "lab-main"},
		// Empty members unpack to nothing: only the limit of the compressed
		// body stops them. The limit falls between two members, where the cut
		// stream would pass for a whole one. The length is not declared.
		{"compressed body at the limit", func(h *harness) int {
			return h.do(http.MethodPost, Path+"lab-main", io.MultiReader(bytes.NewReader(members(MaxBodyBytes))), gz...).Code
		}, 200, "", "lab-main"},
		{"compressed body over the limit", func(h *harness) int {
			body := append(members(MaxBodyBytes+1), gzipped([]byte("more"))...)
			return h.do(http.MethodPost, Path+"lab-main", io.MultiReader(bytes.NewReader(body)), gz...).Code
		}, 400, metrics.BadRequest, "lab-main"},
		{"truncated body", func(h *harness) int {
			r := io.MultiReader(strings.NewReader(goodBody[:30]), iotest.ErrReader(io.ErrUnexpectedEOF))
			return h.do(http.MethodPost, Path+"lab-main", r).Code
		}, 400, metrics.BadRequest, "lab-main"},
		{"unknown exchange", to("no-such-one"), 204, admission.ExchangeOff, metrics.UnknownExchange},
		{"disabled exchange", to("off"), 204, admission.ExchangeOff, "off"},
		{"kill switch", func(h *harness) int { h.gate.Kill.Store(true); return to("lab-main")(h) }, 204, admission.KillSwitch, "lab-main"},
		{"tmax too small", post(`{"id":"r","tmax":6,"imp":[{"id":"1","banner":{"w":300,"h":250}}]}`), 204, engine.Deadline, "lab-main"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			if status := c.send(h); status != c.status {
				t.Fatalf("status %d, want %d", status, c.status)
			}
			if c.reason != "" {
				h.reason(c.reason)
			}
			if h.value("bidder_requests_total", "exchange", c.label) != 1 || h.value("bidder_requests_total") != 1 {
				t.Error("the request is not counted under", c.label)
			}
			if h.gate.Inflight() != 0 {
				t.Error("inflight", h.gate.Inflight())
			}
		})
	}
}

// members is a gzip stream of exactly size bytes: goodBody and then members
// with nothing in them.
func members(size int) []byte {
	out := gzipped([]byte(goodBody))
	empty := gzipped(nil)
	for len(out)+2*len(empty)+2 <= size {
		out = append(out, empty...)
	}
	// The last one is made longer by its extra field.
	var last bytes.Buffer
	w := gzip.NewWriter(&last)
	w.Extra = make([]byte, size-len(out)-len(empty)-2) // 2 is the length of the field
	_ = w.Close()
	return append(out, last.Bytes()...)
}

func TestAnswerHasNoBodyWithoutBids(t *testing.T) {
	h := newHarness(t)
	for _, body := range []string{`{`, `{"id":"r","imp":[{"id":"1"}]}`} {
		if w := h.post("lab-main", body); w.Body.Len() != 0 || w.Header().Get("Content-Type") != "" {
			t.Error(w.Code, w.Body)
		}
	}
	w := h.post("lab-main", goodBody)
	if w.Header().Get("Content-Type") != "application/json" {
		t.Error(w.Header())
	}
}

func TestOtherPathsAndMethods(t *testing.T) {
	h := newHarness(t)
	for _, c := range []struct {
		method, path string
		status       int
	}{
		{http.MethodPost, "/", 404},
		{http.MethodPost, "/openrtb", 404},
		{http.MethodPost, "/openrtb/", 404},
		{http.MethodPost, "/openrtb/lab-main/x", 404},
		{http.MethodPost, "/metrics", 404},
		{http.MethodGet, "/openrtb/lab-main", 405},
		{http.MethodPut, "/openrtb/nobody", 405},
	} {
		if w := h.do(c.method, c.path, strings.NewReader(goodBody)); w.Code != c.status {
			t.Error(c.method, c.path, w.Code)
		}
	}
	if h.value("bidder_requests_total") != 0 || h.value("bidder_nobid_total") != 0 {
		t.Error("not bid requests")
	}
}

// Unknown names never become labels.
func TestUnknownExchangesShareOneSeries(t *testing.T) {
	h := newHarness(t)
	before := h.value("bidder_requests_total", "exchange", metrics.UnknownExchange)
	for i := range 20 {
		h.post(fmt.Sprint("name-", i), goodBody)
	}
	families, err := h.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if strings.HasPrefix(l.GetValue(), "name-") {
					t.Fatal("a name of a request is a label of", f.GetName())
				}
			}
		}
	}
	if h.value("bidder_requests_total", "exchange", metrics.UnknownExchange)-before != 20 {
		t.Fatal("not counted")
	}
}

func TestShed(t *testing.T) {
	t.Run("too many in work", func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		h := newHarness(t, func(o *Options) {
			o.Engine = engineFunc(func(context.Context, *engine.Request) (*engine.Result, error) {
				entered <- struct{}{}
				<-release
				return &engine.Result{Reason: engine.NoCandidates}, nil
			})
		})
		var wg sync.WaitGroup
		for range 100 { // the limit of the harness
			wg.Go(func() { h.post("lab-main", goodBody) })
		}
		for range 100 {
			<-entered
		}
		if h.value("bidder_inflight") != 100 {
			t.Error("gauge", h.value("bidder_inflight"))
		}
		if w := h.post("lab-main", goodBody); w.Code != 204 {
			t.Error(w.Code)
		}
		if h.value("bidder_nobid_total", "reason", "shed") != 1 {
			t.Error("not shed")
		}
		close(release)
		wg.Wait()
		if h.gate.Inflight() != 0 {
			t.Error(h.gate.Inflight())
		}
	})
	t.Run("qps_limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			first, second := h.post("slow", goodBody).Code, h.post("slow", goodBody).Code
			if first != 200 || second != 204 || h.value("bidder_nobid_total", "exchange", "slow", "reason", "shed") != 1 {
				t.Fatal(first, second)
			}
			<-time.After(time.Second)
			if code := h.post("slow", goodBody).Code; code != 200 {
				t.Fatal(code)
			}
		})
	})
	t.Run("stale snapshot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			<-time.After(time.Hour + time.Second)
			if code := h.post("lab-main", goodBody).Code; code != 204 {
				t.Fatal(code)
			}
			h.reason(admission.StaleSnapshot)
		})
	})
}

// The deadline is min(tmax, tmax_default_ms) minus the reserves, from the
// arrival of the data.
func TestDeadline(t *testing.T) {
	for name, c := range map[string]struct {
		tmax string
		want time.Duration
	}{
		"below the default":   {`"tmax":80,`, 25 * time.Millisecond},
		"above the default":   {`"tmax":500,`, 45 * time.Millisecond},
		"absent":              {``, 45 * time.Millisecond},
		"zero":                {`"tmax":0,`, 45 * time.Millisecond},
		"negative":            {`"tmax":-1,`, 45 * time.Millisecond},
		"too large for nanos": {fmt.Sprintf(`"tmax":%d,`, int64(math.MaxInt64)), 45 * time.Millisecond},
		"nothing left":        {`"tmax":10,`, -45 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var got time.Duration
				h := newHarness(t, func(o *Options) {
					o.TmaxDefault, o.NetworkReserve, o.SafetyReserve = 100*time.Millisecond, 30*time.Millisecond, 25*time.Millisecond
					o.Engine = engineFunc(func(_ context.Context, req *engine.Request) (*engine.Result, error) {
						got = time.Until(req.Deadline)
						return &engine.Result{Reason: engine.NoCandidates}, nil
					})
				})
				h.post("lab-main", `{`+c.tmax+`"id":"r","imp":[{"id":"1","banner":{"w":300,"h":250}}]}`)
				if c.want < 0 {
					if got >= 0 {
						t.Fatal("deadline in", got)
					}
					return
				}
				if got != c.want {
					t.Fatal("deadline in", got, "want", c.want)
				}
			})
		})
	}
}

// The deadline is checked before the answer is sent: bids that are late become
// 204. The delay for experiments is what makes them late here.
func TestLateAnswerAndDelay(t *testing.T) {
	for name, c := range map[string]struct {
		delay        time.Duration
		share        float64
		status       int
		took         time.Duration
		reasonIfLate openrtb.Reason
	}{
		"no delay":          {0, 1, 200, 0, ""},
		"share 0":           {time.Second, 0, 200, 0, ""},
		"within":            {20 * time.Millisecond, 1, 200, 20 * time.Millisecond, ""},
		"at the deadline":   {45 * time.Millisecond, 1, 204, 45 * time.Millisecond, engine.Deadline},
		"after it":          {200 * time.Millisecond, 1, 204, 200 * time.Millisecond, engine.Deadline},
		"just before it":    {45*time.Millisecond - 1, 1, 200, 45*time.Millisecond - 1, ""},
		"delay is negative": {-time.Second, 1, 200, 0, ""},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t, func(o *Options) {
					o.TmaxDefault, o.NetworkReserve, o.SafetyReserve = 100*time.Millisecond, 30*time.Millisecond, 25*time.Millisecond
					o.Delay, o.DelayShare = c.delay, c.share
				})
				start := time.Now()
				w := h.post("lab-main", goodBody)
				if w.Code != c.status || time.Since(start) != c.took {
					t.Fatal(w.Code, time.Since(start))
				}
				if c.reasonIfLate != "" {
					h.reason(c.reasonIfLate)
					if w.Body.Len() != 0 || h.value("bidder_bids_total") != 0 {
						t.Fatal("a late bid was sent")
					}
				}
			})
		})
	}
}

func TestDelayShare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, func(o *Options) { o.Delay, o.DelayShare = time.Second, 0.25 })
		delayed := 0
		for range 2000 {
			start := time.Now()
			h.post("lab-main", goodBody)
			if time.Since(start) > 0 {
				delayed++
			}
		}
		// 500 expected, the standard deviation is 19.
		if delayed < 380 || delayed > 620 {
			t.Fatal(delayed)
		}
	})
}

func TestFaults(t *testing.T) {
	// What a panic or an error may carry: the number of the user and a token.
	secret := userID + " SECRET-TOKEN"
	for name, e := range map[string]engineFunc{
		"panic": func(context.Context, *engine.Request) (*engine.Result, error) { panic(secret) },
		"panic with the request": func(_ context.Context, req *engine.Request) (*engine.Result, error) {
			panic(fmt.Errorf("%s %v", secret, req.OpenRTB.UserID[:]))
		},
		"runtime error": func(context.Context, *engine.Request) (*engine.Result, error) {
			short := strings.Fields(secret)
			return nil, errors.New(short[len(secret)])
		},
		"error of the engine": func(context.Context, *engine.Request) (*engine.Result, error) {
			return nil, errors.New("cannot build")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(o *Options) { o.Engine = e })
			if w := h.post("lab-main", goodBody); w.Code != 204 {
				t.Fatal(w.Code)
			}
			h.reason(engine.NoCandidates)
			if h.gate.Inflight() != 0 {
				t.Error("inflight", h.gate.Inflight())
			}
			panics := 1.0
			if name == "error of the engine" {
				panics = 0
			}
			if h.value("bidder_panics_total") != panics {
				t.Error("panics", h.value("bidder_panics_total"))
			}
			log := h.logs.String()
			if log == "" {
				t.Fatal("nothing is logged")
			}
			for _, secret := range []string{userID, "SECRET", "155 28 15"} {
				if strings.Contains(log, secret) {
					t.Error("the log holds", secret, log)
				}
			}
		})
	}
}

// After a panic the connection and the server live on.
func TestPanicKeepsTheConnection(t *testing.T) {
	calls := 0
	h := newHarness(t, func(o *Options) {
		o.Engine = engineFunc(func(context.Context, *engine.Request) (*engine.Result, error) {
			calls++ // one connection: the calls follow one another
			if calls == 1 {
				panic("boom")
			}
			return &engine.Result{Reason: engine.LowValue}, nil
		})
	})
	c := h.serve(nil).dial(t)
	for range 2 {
		c.send(rawRequest("lab-main", goodBody))
		if status, _ := c.answer(); status != 204 {
			t.Fatal(status)
		}
	}
	if calls != 2 || h.value("bidder_panics_total") != 1 || h.gate.Inflight() != 0 {
		t.Fatal(calls, h.gate.Inflight())
	}
}

// Every request is counted once: bids or one reason.
func TestRequestsAreBidsPlusReasons(t *testing.T) {
	calls := 0
	var core Engine
	h := newHarness(t, func(o *Options) {
		core = newEngine(t, nil, o.Now)
		o.Engine = engineFunc(func(ctx context.Context, req *engine.Request) (*engine.Result, error) {
			switch calls++; {
			case calls%7 == 0:
				panic("boom")
			case calls%5 == 0:
				return nil, errors.New("fault")
			case calls%2 == 0:
				return &engine.Result{Body: []byte("{}"), Bids: make([]engine.Bid, 3)}, nil
			}
			return core.Handle(ctx, req, nil)
		})
	})
	n := 0
	for range 10 {
		for _, name := range []string{"lab-main", "off", "slow", "nobody"} {
			for _, body := range []string{goodBody, `{`, `{"id":"r","imp":[{"id":"1"}]}`, strings.Repeat(" ", MaxBodyBytes+1)} {
				h.post(name, body)
				n++
			}
		}
		h.gate.Kill.Store(!h.gate.Kill.Load())
	}
	for _, name := range []string{"lab-main", "off", "slow", metrics.UnknownExchange} {
		requests := h.value("bidder_requests_total", "exchange", name)
		counted := h.value("bidder_bids_total", "exchange", name) + h.value("bidder_nobid_total", "exchange", name)
		if requests != float64(n/4) || counted != requests {
			t.Error(name, requests, counted)
		}
	}
	if h.value("bidder_bids_total") == 0 || h.value("bidder_panics_total") == 0 || h.gate.Inflight() != 0 {
		t.Error("the mix has no bids or panics, or a request stays in work")
	}
}

// A request waits for the handler: it is shed by the time since its data came,
// and that time is taken off its deadline.
func TestQueueWait(t *testing.T) {
	// The wait is what is tested: there is no event to wait for.
	const held = 100 * time.Millisecond
	hold := func(*http.Request) {
		ctx, cancel := context.WithTimeout(context.Background(), held)
		defer cancel()
		<-ctx.Done()
	}
	const step = 10 * time.Millisecond // of the kernel clock, at its coarsest

	t.Run("shed", func(t *testing.T) {
		h := newHarness(t)
		h.gate = admission.NewGate(h.fresh, 100, 5*time.Millisecond)
		h.handler.o.Gate = h.gate
		c := h.serve(hold).dial(t)
		c.send(rawRequest("lab-main", goodBody))
		if status, _ := c.answer(); status != 204 {
			t.Fatal(status)
		}
		h.reason(admission.Shed)
		if h.value("bidder_engine_seconds", "stage", "queue") != 1 || h.value("bidder_queue_wait_unknown_total") != 0 {
			t.Error("the wait is not measured")
		}
	})
	t.Run("taken off the deadline", func(t *testing.T) {
		var left time.Duration
		h := newHarness(t, func(o *Options) {
			o.TmaxDefault, o.NetworkReserve, o.SafetyReserve = time.Minute, 0, 0
			o.Engine = engineFunc(func(_ context.Context, req *engine.Request) (*engine.Result, error) {
				left = time.Until(req.Deadline)
				return &engine.Result{Reason: engine.NoCandidates}, nil
			})
		})
		c := h.serve(hold).dial(t)
		// The second request of a connection counts from its own data: from
		// those of the first one it would be older than the time since it was
		// sent.
		for i := range 2 {
			before := time.Now()
			c.send(rawRequest("lab-main", goodBody))
			c.answer()
			if left > time.Minute-held+step || left < time.Minute-time.Since(before)-step {
				t.Fatal("request", i+1, "left", left)
			}
		}
	})
	// A client that pipelines sends the second request with the first: it
	// waits while the first one is served, and that is counted.
	t.Run("pipelined", func(t *testing.T) {
		h := newHarness(t)
		h.gate = admission.NewGate(h.fresh, 100, held/2)
		h.handler.o.Gate = h.gate
		served := 0 // one connection: the requests follow one another
		c := h.serve(func(r *http.Request) {
			if served++; served == 1 {
				hold(r)
			}
		}).dial(t)
		c.send(rawRequest("lab-main", goodBody) + rawRequest("lab-main", goodBody))
		for range 2 {
			if status, _ := c.answer(); status != 204 {
				t.Fatal(status)
			}
		}
		if h.value("bidder_nobid_total", "reason", "shed") != 2 {
			t.Fatal("not both shed")
		}
	})
}

// Without a socket the wait is 0 and counted, not a refusal.
func TestUnknownWaitIsNotARefusal(t *testing.T) {
	h := newHarness(t)
	h.gate = admission.NewGate(h.fresh, 100, 0)
	h.handler.o.Gate = h.gate
	if w := h.post("lab-main", goodBody); w.Code != 200 || h.value("bidder_queue_wait_unknown_total") != 1 {
		t.Fatal(w.Code)
	}
}

func TestSlowAndGoneClients(t *testing.T) {
	headers := "POST /openrtb/%s HTTP/1.1\r\nHost: b\r\nContent-Length: 100\r\n\r\n"
	short := func(o *Options) { o.TmaxDefault = 200 * time.Millisecond }

	// The body never comes: the request does not stay in work.
	t.Run("slow", func(t *testing.T) {
		h := newHarness(t, short)
		c := h.serve(nil).dial(t)
		c.send(fmt.Sprintf(headers, "lab-main"))
		if status, _ := c.answer(); status != 204 {
			t.Fatal(status)
		}
		h.reason(engine.Deadline)
		if h.gate.Inflight() != 0 {
			t.Fatal(h.gate.Inflight())
		}
	})
	// net/http reads the body of a refused request before it answers: that
	// reading is bounded too.
	t.Run("slow and refused", func(t *testing.T) {
		h := newHarness(t, short)
		c := h.serve(nil).dial(t)
		for _, name := range []string{"off"} {
			c.send(fmt.Sprintf(headers, name))
			if status, _ := c.answer(); status != 204 {
				t.Fatal(status)
			}
		}
		h.reason(admission.ExchangeOff)
	})
	t.Run("gone", func(t *testing.T) {
		h := newHarness(t)
		l := h.serve(nil)
		c := l.dial(t)
		c.send(fmt.Sprintf(headers, "lab-main") + `{"id":`)
		_ = c.Close()
		<-l.done
		h.reason(metrics.BadRequest)
		if h.gate.Inflight() != 0 {
			t.Fatal(h.gate.Inflight())
		}
	})
}

func TestDrainClosesConnections(t *testing.T) {
	h := newHarness(t)
	c := h.serve(nil).dial(t)
	ask := func() (status int, closes bool) {
		c.send(rawRequest("lab-main", goodBody))
		res, err := http.ReadResponse(c.r, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		return res.StatusCode, res.Close
	}
	if status, closes := ask(); status != 200 || closes {
		t.Fatal(status, closes)
	}
	h.handler.Drain()
	if status, closes := ask(); status != 200 || !closes {
		t.Fatal(status, closes)
	}
	if _, err := c.r.ReadByte(); err != io.EOF {
		t.Fatal("the connection is open:", err)
	}
}

// Concurrent requests share the pooled buffers: run with -race.
func TestConcurrentRequests(t *testing.T) {
	h := newHarness(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 100 {
				body := strings.Replace(goodBody, `"r1"`, fmt.Sprintf(`"r-%d-%d"`, i, j), 1)
				header := []string{}
				data := []byte(body)
				if j%2 == 0 {
					data, header = gzipped(data), []string{"Content-Encoding", "gzip"}
				}
				w := h.do(http.MethodPost, Path+"lab-main", bytes.NewReader(data), header...)
				if want := fmt.Sprintf(`"r-%d-%d"`, i, j); !strings.Contains(w.Body.String(), want) {
					t.Error("another request answered", w.Body)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestWarm(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Delay, o.DelayShare = time.Hour, 1 })
	ctx := context.Background()
	if s := h.handler.Warm(ctx, "lab-main", strings.NewReader(goodBody), ""); s != 200 {
		t.Fatal(s)
	}
	if s := h.handler.Warm(ctx, "lab-main", bytes.NewReader(gzipped([]byte(goodBody))), "gzip"); s != 200 {
		t.Fatal(s)
	}
	if s := h.handler.Warm(ctx, "nobody", strings.NewReader(goodBody), ""); s != 204 {
		t.Fatal(s)
	}
	h.gate.Kill.Store(true) // no admission
	if s := h.handler.Warm(ctx, "slow", strings.NewReader(goodBody), ""); s != 200 {
		t.Fatal(s)
	}
	for _, name := range []string{"bidder_requests_total", "bidder_bids_total", "bidder_nobid_total", "bidder_engine_seconds",
		"bidder_candidates", "bidder_profile_total"} {
		if v := h.value(name); v != 0 {
			t.Error("the warm-up shows in", name, v)
		}
	}
	h.handler.o.Engine = engineFunc(func(context.Context, *engine.Request) (*engine.Result, error) { panic("boom") })
	if s := h.handler.Warm(ctx, "lab-main", strings.NewReader(goodBody), ""); s != 204 || h.value("bidder_panics_total") != 0 {
		t.Fatal(s)
	}
}

// The requests of the tests do not depend on the speed of the machine: one that
// takes longer than any tmax of an exchange still bids.
func TestSlowMachineStillBids(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, func(o *Options) { o.Delay, o.DelayShare = time.Minute, 1 })
		if w := h.post("lab-main", goodBody); w.Code != 200 {
			t.Fatal(w.Code)
		}
	})
}

func TestContentEncodingCase(t *testing.T) {
	h := newHarness(t)
	for encoding, body := range map[string][]byte{
		"GZip": gzipped([]byte(goodBody)), "GZIP": gzipped([]byte(goodBody)), "Identity": []byte(goodBody),
	} {
		w := h.do(http.MethodPost, Path+"lab-main", bytes.NewReader(body), "Content-Encoding", encoding)
		if w.Code != 200 {
			t.Error(encoding, w.Code)
		}
	}
}

func TestEngineErrorsAreCounted(t *testing.T) {
	h := newHarness(t, func(o *Options) {
		o.Engine = engineFunc(func(context.Context, *engine.Request) (*engine.Result, error) {
			return nil, errors.New("fault")
		})
	})
	h.post("lab-main", goodBody)
	h.handler.Warm(context.Background(), "lab-main", strings.NewReader(goodBody), "")
	if n := h.value("bidder_engine_errors_total"); n != 1 || h.value("bidder_panics_total") != 0 {
		t.Fatal("errors of the engine", n)
	}
}

// A zero for a step that did not run would pull the quantiles down.
func TestStepsThatDidNotRunAreNotObserved(t *testing.T) {
	all := []string{"index", "domains", "filtered", "kept", "top", "priced"}
	for name, c := range map[string]struct {
		body   string
		stages []string
		steps  []string
	}{
		"no supply": {`{"id":"r","imp":[{"id":"1","banner":{"w":1,"h":1}}]}`, nil, nil},
		"filtered out": {
			`{"id":"r","imp":[{"id":"1","bidfloor":1000,"banner":{"w":300,"h":250}}]}`,
			[]string{"index", "filter"}, all[:4],
		},
		"no price": {
			`{"id":"r","imp":[{"id":"1","bidfloor":150,"banner":{"w":300,"h":250}}]}`,
			[]string{"index", "filter", "model", "price"}, all,
		},
		"bid": {goodBody, []string{"index", "filter", "model", "price"}, all},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.post("lab-main", c.body)
			for _, stage := range []string{"index", "filter", "model", "price"} {
				want := 0.0
				if slices.Contains(c.stages, stage) {
					want = 1
				}
				if got := h.value("bidder_engine_seconds", "stage", stage); got != want {
					t.Error("stage", stage, got)
				}
			}
			for _, step := range all {
				want := 0.0
				if slices.Contains(c.steps, step) {
					want = 1
				}
				if got := h.value("bidder_candidates", "step", step); got != want {
					t.Error("step", step, got)
				}
			}
		})
	}
}

// Real exchanges forbid hundreds of domains: such a request is an ordinary one.
func TestHundredsOfBlockedDomains(t *testing.T) {
	domains := make([]string, 1000)
	for i := range domains {
		domains[i] = fmt.Sprintf(`"advertiser-%d.example"`, i)
	}
	h := newHarness(t)
	body := strings.Replace(goodBody, `"site"`, `"badv":[`+strings.Join(domains, ",")+`],"site"`, 1)
	if len(body) < 20<<10 {
		t.Fatal("a short body", len(body))
	}
	if w := h.post("lab-main", body); w.Code != 200 {
		t.Fatal(w.Code)
	}
	blocked := strings.Replace(body, `"badv":[`, `"badv":["SHOP.example",`, 1)
	if w := h.post("lab-main", blocked); w.Code != 204 {
		t.Fatal("a forbidden domain is bid for:", w.Code)
	}
}
