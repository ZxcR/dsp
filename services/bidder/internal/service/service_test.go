package service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/httpapi"
	"dsp-lab/services/bidder/internal/metrics"
)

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

func TestDrainPlan(t *testing.T) {
	pause, grace, err := drainPlan(15 * time.Second)
	if err != nil || pause != 5*time.Second || grace != 2500*time.Millisecond {
		t.Fatal(pause, grace, err)
	}
	if pause+grace+pollerWait+7*time.Second > 15*time.Second {
		t.Fatal("over drain_s")
	}
	if _, _, err := drainPlan(13 * time.Second); err != nil {
		t.Fatal(err)
	}
	if _, _, err := drainPlan(12 * time.Second); err == nil {
		t.Fatal("too short")
	}
}

func TestCheckSettings(t *testing.T) {
	good := func() *config.Config {
		cfg, err := config.Load([]string{"DSP_CONFIG_DIR=../../../../configs",
			"DSP_BIDDER_EVENT_URL=http://tracker", "DSP_FILES_DIR=/tmp", "DSP_KAFKA_BROKERS=k:9092"})
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	if err := check(good()); err != nil {
		t.Fatal(err)
	}
	for name, spoil := range map[string]func(c *config.Config){
		"bidder.event_url":  func(c *config.Config) { c.Bidder.EventURL = "" },
		"files.dir":         func(c *config.Config) { c.Files.Dir = "" },
		"kafka.brokers":     func(c *config.Config) { c.Kafka.Brokers = "" },
		"bidder.http_addr":  func(c *config.Config) { c.Bidder.HTTPAddr = "" },
		"max_imps":          func(c *config.Config) { c.Bidder.MaxImps = 0 },
		"tmax_default_ms":   func(c *config.Config) { c.Bidder.TmaxDefaultMS = 0 },
		"queue_limit_ms":    func(c *config.Config) { c.Bidder.QueueLimitMS = -1 },
		"rebuild_interval":  func(c *config.Config) { c.Snapshot.RebuildIntervalS = 0 },
		"max_age_s":         func(c *config.Config) { c.Snapshot.MaxAgeS = 0 },
		"explore_share":     func(c *config.Config) { c.Bidder.ExploreShare = 1.5 },
		"max_inflight_per_": func(c *config.Config) { c.Bidder.MaxInflightPerCPU = 0 },
	} {
		c := good()
		spoil(c)
		if err := check(c); err == nil || !strings.Contains(err.Error(), name) {
			t.Error(name, err)
		}
	}
}

// pipeListener serves connections in memory, so that a test of the stop runs on
// the clock of synctest.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

type answer struct {
	status int
	closes bool
	err    error
}

// ask sends one request on a new connection; its answer comes on the channel.
func (l *pipeListener) ask(path string) <-chan answer {
	out := make(chan answer, 1)
	client, server := net.Pipe()
	go func() {
		defer func() { _ = client.Close() }()
		select {
		case l.conns <- server:
		case <-l.closed:
			out <- answer{err: net.ErrClosed}
			return
		}
		if _, err := io.WriteString(client, "POST "+path+" HTTP/1.1\r\nHost: b\r\nContent-Length: 0\r\n\r\n"); err != nil {
			out <- answer{err: err}
			return
		}
		res, err := http.ReadResponse(bufio.NewReader(client), nil)
		if err != nil {
			out <- answer{err: err}
			return
		}
		_ = res.Body.Close()
		out <- answer{status: res.StatusCode, closes: res.Close}
	}()
	return out
}

// The stop: the request in work is answered, a new one is taken during the
// pause, and one that hangs does not hold the program past the drain.
func TestStop(t *testing.T) {
	for name, hangs := range map[string]bool{"clean": false, "a request hangs": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const pause, grace = 5 * time.Second, 3 * time.Second
				release := make(chan struct{})
				var draining sync.Map
				server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/slow":
						<-release
					case "/new":
						if _, ok := draining.Load(true); ok {
							w.Header().Set("Connection", "close")
						}
					}
					w.WriteHeader(http.StatusNoContent)
				})}
				l := &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
				ctx, stop := context.WithCancel(context.Background())
				stopped := make(chan error, 1)
				logger := slog.New(slog.DiscardHandler)
				go func() {
					stopped <- serve(ctx, logger, server, l, func() { draining.Store(true, true) }, pause, grace)
				}()

				inWork := l.ask("/slow")
				synctest.Wait()
				start := time.Now()
				stop()
				synctest.Wait()
				next(pause - time.Millisecond)
				if a := <-l.ask("/new"); a.status != http.StatusNoContent || !a.closes {
					t.Fatal("during the pause", a)
				}
				next(2 * time.Millisecond)
				if a := <-l.ask("/new"); a.err == nil {
					t.Fatal("taken after the pause", a)
				}
				if !hangs {
					close(release)
					if a := <-inWork; a.status != http.StatusNoContent {
						t.Fatal("in work", a)
					}
				}
				err := <-stopped
				took := time.Since(start)
				if hangs {
					if !errors.Is(err, errCut) || took != pause+grace {
						t.Fatal(err, took)
					}
					if a := <-inWork; a.err == nil {
						t.Fatal("the hung request is answered", a)
					}
					close(release)
					return
				}
				// Shutdown polls, with pauses of at most half a second.
				if err != nil || took < pause || took > pause+time.Second {
					t.Fatal(err, took)
				}
			})
		})
	}
}

func TestServerThatCannotServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
		_ = l.Close()
		err := serve(context.Background(), slog.New(slog.DiscardHandler), &http.Server{}, l, func() {}, time.Second, time.Second)
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal(err)
		}
	})
}

func TestStartFails(t *testing.T) {
	base := map[string]string{
		"DSP_CONFIG_DIR": "../../../../configs", "DSP_BIDDER_EVENT_URL": "http://tracker",
		"DSP_FILES_DIR": t.TempDir(), "DSP_TOKEN_KEYS": "1:" + strings.Repeat("ab", 32),
		"DSP_BIDDER_HTTP_ADDR": "127.0.0.1:0", "DSP_BIDDER_ADMIN_ADDR": "127.0.0.1:0",
		"DSP_KAFKA_BROKERS": "127.0.0.1:1",
	}
	for name, c := range map[string]struct{ variable, value, want string }{
		"no keys":        {"DSP_TOKEN_KEYS", "", "DSP_TOKEN_KEYS"},
		"no event url":   {"DSP_BIDDER_EVENT_URL", "", "bidder.event_url"},
		"no folder":      {"DSP_FILES_DIR", "/no/such/folder", "files.dir"},
		"no brokers":     {"DSP_KAFKA_BROKERS", "", "kafka.brokers"},
		"short drain":    {"DSP_BIDDER_DRAIN_S", "5", "drain_s"},
		"address":        {"DSP_BIDDER_HTTP_ADDR", "SECRET-nonsense", "bidder.http_addr"},
		"engine setting": {"DSP_BIDDER_TOP_K", "0", "top k"},
	} {
		t.Run(name, func(t *testing.T) {
			environ := []string{c.variable + "=" + c.value}
			for k, v := range base {
				if k != c.variable {
					environ = append(environ, k+"="+v)
				}
			}
			var logs lockedBuffer
			err := obs.RunWith(context.Background(), "bidder", environ, &logs, Work(time.Now))
			if err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "SECRET") {
				t.Fatal(err)
			}
		})
	}
}

type warmCount struct {
	bodies    []string
	encodings []string
	cancel    context.CancelFunc
}

func (w *warmCount) Warm(_ context.Context, exchange string, body io.Reader, encoding string) int {
	data, _ := io.ReadAll(body)
	w.bodies, w.encodings = append(w.bodies, exchange+" "+string(data)), append(w.encodings, encoding)
	if w.cancel != nil {
		w.cancel()
	}
	return http.StatusOK
}

func TestWarmUp(t *testing.T) {
	exchanges := []config.Exchange{{ID: 1, Name: "a", Enabled: false}, {ID: 2, Name: "b", Enabled: true}, {ID: 3, Name: "c", Enabled: true}}
	limited := campaign(2, 1)
	limited.Targeting = &dspv1.Targeting{ExchangeIds: []uint32{3}, Regions: []string{"MOW"}}
	s := &dspv1.Snapshot{Campaigns: []*dspv1.Campaign{campaign(1, 1), limited}}

	w := &warmCount{}
	if sent, bids := warmUp(context.Background(), w, s, exchanges); sent != 1000 || bids != 1000 || len(w.bodies) != 1000 {
		t.Fatal(sent, bids)
	}
	gzips := 0
	for i, body := range w.bodies {
		if strings.HasPrefix(body, "a ") {
			t.Fatal("a disabled exchange")
		}
		if w.encodings[i] == "gzip" {
			gzips++
		}
	}
	last := w.bodies[998]
	if gzips != 250 || !strings.HasPrefix(last, "c ") || !strings.Contains(last, "MOW") {
		t.Fatal(gzips, last)
	}
	// Nothing enabled or nothing loaded: no panic.
	if sent, _ := warmUp(context.Background(), w, s, exchanges[:1]); sent != 0 {
		t.Fatal(sent)
	}
	if sent, _ := warmUp(context.Background(), &warmCount{}, &dspv1.Snapshot{}, exchanges); sent != 1000 {
		t.Fatal(sent)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := &warmCount{cancel: cancel}
	if sent, _ := warmUp(ctx, stopped, s, exchanges); sent != 1 {
		t.Fatal("goes on after the stop", sent)
	}
}

// assembled is the server of the program over a handler with no exchanges.
func assembled(logs io.Writer) *http.Server {
	handler := httpapi.New(httpapi.Options{
		Now: time.Now, TmaxDefault: 100 * time.Millisecond,
		Metrics: metrics.New(prometheus.NewRegistry(), nil, metrics.Gauges{
			Inflight: zero, SnapshotAge: zero, SnapshotVersion: zero, SnapshotRejected: zero, ModelVersion: zero,
		}),
	})
	return newServer(handler, obs.NewThrottle(slog.New(slog.NewJSONHandler(logs, nil))), 0)
}

func zero() float64 { return 0 }

// A connection that has sent nothing is no request: it neither holds the stop
// nor fails it. The connection is real and younger than the 5 s after which
// Shutdown would drop it by itself.
func TestStopWithASilentConnection(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() {
		stopped <- serve(ctx, slog.New(slog.DiscardHandler), assembled(io.Discard), listener,
			func() {}, time.Millisecond, time.Second)
	}()
	silent, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = silent.Close() }()
	// Connections are accepted in order: the answer on the next one says that
	// the silent one has been.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+"/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	stop()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

// The server of the program bounds slow headers and idle connections.
func TestServerTimeouts(t *testing.T) {
	for name, c := range map[string]struct {
		send     string
		answered bool
		want     time.Duration
	}{
		"slow headers": {"POST /openrtb/x HTTP/1.1\r\nHost:", false, 5 * time.Second},
		"idle":         {"GET /x HTTP/1.1\r\nHost: b\r\n\r\n", true, 2 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}
				server := assembled(io.Discard)
				served := make(chan error, 1)
				go func() { served <- server.Serve(l) }()
				client, conn := net.Pipe()
				defer func() {
					_ = client.Close()
					_ = server.Close()
					if err := <-served; !errors.Is(err, http.ErrServerClosed) {
						t.Error(err)
					}
				}()
				l.conns <- conn
				if _, err := io.WriteString(client, c.send); err != nil {
					t.Fatal(err)
				}
				r := bufio.NewReader(client)
				if c.answered {
					res, err := http.ReadResponse(r, nil)
					if err != nil {
						t.Fatal(err)
					}
					_ = res.Body.Close()
				}
				start := time.Now()
				// Far above the limit: a connection that is never closed fails.
				_ = client.SetReadDeadline(start.Add(time.Hour))
				if _, err := r.ReadByte(); !errors.Is(err, io.EOF) || time.Since(start) != c.want {
					t.Fatal(err, "after", time.Since(start))
				}
			})
		})
	}
}

// failingListener fails once, as a process out of descriptors does.
type failingListener struct {
	*pipeListener
	failed atomic.Bool
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.failed.CompareAndSwap(false, true) {
		return nil, &net.OpError{
			Op: "accept", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(10, 1, 2, 3), Port: 8080},
			Err: os.NewSyscallError("accept4", syscall.EMFILE),
		}
	}
	return l.pipeListener.Accept()
}

// The log says what kind of error the server met, and no address (I9).
func TestServerErrorsKeepTheKind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs lockedBuffer
		l := &failingListener{pipeListener: &pipeListener{conns: make(chan net.Conn), closed: make(chan struct{})}}
		server := assembled(&logs)
		served := make(chan error, 1)
		go func() { served <- server.Serve(l) }()
		next(time.Second) // the server retries after a pause
		_ = server.Close()
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
		log := logs.String()
		if !strings.Contains(log, "cannot accept connections") || !strings.Contains(log, "too many open files") {
			t.Error("the kind is lost:", log)
		}
		if strings.Contains(log, "10.1.2.3") || strings.Contains(log, "8080") {
			t.Error("an address is logged:", log)
		}
	})
}
