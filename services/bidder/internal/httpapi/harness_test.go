package httpapi

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/engine"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/metrics"
	"dsp-lab/services/bidder/internal/openrtb"
)

// userID is the number of the user of the requests of the tests.
const userID = "9b1c0f6ae2f84d0e8e6b5a4c3d2e1f00"

// goodBody has no tmax, so that its deadline is tmax_default_ms of the test: an
// hour unless the test is about deadlines.
const goodBody = `{"id":"r1","imp":[{"id":"1","banner":{"w":300,"h":250}}],"site":{"domain":"news.example"},` +
	`"user":{"buyeruid":"` + userID + `"}}`

var exchanges = []config.Exchange{
	{ID: 1, Name: "lab-main", Enabled: true, Currency: "RUB", DefaultAuctionType: 1, SendsBurl: true},
	{ID: 2, Name: "off", Enabled: false, Currency: "RUB", DefaultAuctionType: 1},
	{ID: 3, Name: "slow", Enabled: true, Currency: "RUB", DefaultAuctionType: 1, QPSLimit: 1},
}

var keys = func() *token.Keyring {
	k, err := token.ParseKeys("1:" + strings.Repeat("ab", 32))
	if err != nil {
		panic(err)
	}
	return k
}()

func campaign(id uint32) *dspv1.Campaign {
	return &dspv1.Campaign{
		Id: id, AdvertiserId: 100 + id%7, Active: true, Timezone: "UTC", PacingAsap: true,
		Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: 100_000_000, MaxBidMicros: 200_000,
		Targeting: &dspv1.Targeting{},
		Creatives: []*dspv1.Creative{{Id: id*10 + 1, Width: 300, Height: 250, Adomain: "shop.example", ImageUrl: "https://c.example/1.png"}},
	}
}

func newEngine(t testing.TB, campaigns []*dspv1.Campaign, now func() time.Time) *engine.Engine {
	t.Helper()
	clock, err := bizclock.New(now, bizclock.Settings{})
	if err != nil {
		t.Fatal(err)
	}
	builder, err := openrtb.NewBuilder(keys, "http://t.example", 60)
	if err != nil {
		t.Fatal(err)
	}
	e, err := engine.New(engine.Options{
		Now: now, Clock: clock, Shares: lease.Stub{}, Builder: builder,
		MinTime: 5 * time.Millisecond, ProfileTimeout: 10 * time.Millisecond,
		MaxCandidates: 1000, TopK: 30, ShadingGrid: 24, GlobalMaxBidMicros: 5_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if skipped := e.SetSnapshot(&dspv1.Snapshot{Version: 1, Campaigns: campaigns}); len(skipped) != 0 {
		t.Fatal(skipped)
	}
	return e
}

type engineFunc func(ctx context.Context, req *engine.Request) (*engine.Result, error)

func (f engineFunc) Handle(ctx context.Context, req *engine.Request, _ engine.ProfileFetcher) (*engine.Result, error) {
	return f(ctx, req)
}

// lockedBuffer is a log that may be written from any goroutine.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type harness struct {
	t        testing.TB
	handler  *Handler
	gate     *admission.Gate
	fresh    *admission.Freshness
	registry *prometheus.Registry
	logs     *lockedBuffer
	errs     *obs.Throttle
}

// newHarness makes a handler over one campaign; change may alter the options.
func newHarness(t testing.TB, change ...func(*Options)) *harness {
	t.Helper()
	h := &harness{t: t, registry: prometheus.NewRegistry(), logs: &lockedBuffer{}}
	h.errs = obs.NewThrottle(slog.New(slog.NewJSONHandler(h.logs, nil)))
	h.fresh = admission.NewFreshness(time.Now(), time.Hour)
	h.fresh.Confirm(time.Now())
	// The queue limit is far above what a slow machine can add.
	h.gate = admission.NewGate(h.fresh, 100, time.Hour)
	zero := func() float64 { return 0 }
	o := Options{
		Now: time.Now, Gate: h.gate, Errors: h.errs, Exchanges: exchanges, MaxImps: 4,
		Metrics: metrics.New(h.registry, []string{"lab-main", "off", "slow"}, metrics.Gauges{
			Inflight:    func() float64 { return float64(h.gate.Inflight()) },
			SnapshotAge: zero, SnapshotVersion: zero, SnapshotRejected: zero, ModelVersion: zero,
		}),
		// Reserves far below tmax: a slow machine does not run out of time.
		TmaxDefault: time.Hour, NetworkReserve: time.Millisecond, SafetyReserve: time.Millisecond,
	}
	for _, f := range change {
		f(&o)
	}
	if o.Engine == nil {
		o.Engine = newEngine(t, []*dspv1.Campaign{campaign(1)}, o.Now)
	}
	h.handler = New(o)
	return h
}

func (h *harness) do(method, path string, body io.Reader, header ...string) *httptest.ResponseRecorder {
	h.t.Helper()
	r := httptest.NewRequest(method, path, body)
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	h.handler.ServeHTTP(w, r)
	return w
}

func (h *harness) post(exchange, body string) *httptest.ResponseRecorder {
	h.t.Helper()
	return h.do(http.MethodPost, Path+exchange, strings.NewReader(body))
}

// value sums the counters, gauges or numbers of observations of a metric whose
// labels include these pairs.
func (h *harness) value(name string, labels ...string) float64 {
	h.t.Helper()
	families, err := h.registry.Gather()
	if err != nil {
		h.t.Fatal(err)
	}
	sum := 0.0
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	series:
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			for i := 0; i+1 < len(labels); i += 2 {
				if got[labels[i]] != labels[i+1] {
					continue series
				}
			}
			sum += m.GetCounter().GetValue() + m.GetGauge().GetValue() + float64(m.GetHistogram().GetSampleCount())
		}
	}
	return sum
}

// reason fails unless exactly one request without bids was counted, with it.
func (h *harness) reason(want openrtb.Reason) {
	h.t.Helper()
	if all, one := h.value("bidder_nobid_total"), h.value("bidder_nobid_total", "reason", string(want)); all != 1 || one != 1 {
		h.t.Errorf("want one %q, got %v of %v", want, one, all)
	}
}

func gzipped(data []byte) []byte {
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	_, _ = w.Write(data)
	_ = w.Close()
	return out.Bytes()
}

// live is a real server on the loopback.
type live struct {
	addr string
	// done gets a value after every request.
	done chan struct{}
}

// serve starts a server; before runs before each request reaches the handler.
func (h *harness) serve(before func(*http.Request)) *live {
	h.t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		h.t.Fatal(err)
	}
	l := &live{addr: listener.Addr().String(), done: make(chan struct{}, 100)}
	server := &http.Server{
		ConnContext: admission.ConnContext,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() { l.done <- struct{}{} }()
			if before != nil {
				before(r)
			}
			h.handler.ServeHTTP(w, r)
		}),
		ErrorLog: slog.NewLogLogger(slog.NewJSONHandler(h.logs, nil), slog.LevelError),
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	h.t.Cleanup(func() {
		_ = server.Close()
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			h.t.Error("server:", err)
		}
	})
	return l
}

type conn struct {
	net.Conn
	t testing.TB
	r *bufio.Reader
}

func (l *live) dial(t testing.TB) *conn {
	t.Helper()
	c, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", l.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	// A test that waits for an answer that never comes fails, not hangs.
	_ = c.SetDeadline(time.Now().Add(time.Minute))
	return &conn{Conn: c, t: t, r: bufio.NewReader(c)}
}

func (c *conn) send(data string) {
	c.t.Helper()
	if _, err := io.WriteString(c, data); err != nil {
		c.t.Fatal(err)
	}
}

func rawRequest(exchange, body string) string {
	r := httptest.NewRequest(http.MethodPost, "http://bidder"+Path+exchange, strings.NewReader(body))
	var out bytes.Buffer
	if err := r.Write(&out); err != nil {
		panic(err)
	}
	return out.String()
}

func (c *conn) answer() (status int, body string) {
	c.t.Helper()
	res, err := http.ReadResponse(c.r, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return res.StatusCode, string(data)
}
