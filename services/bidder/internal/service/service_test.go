package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/targeting"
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

func campaign(id uint32) *dspv1.Campaign {
	return &dspv1.Campaign{
		Id: id, AdvertiserId: 7, Active: true, Timezone: "UTC", PacingAsap: true,
		Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: 100_000_000, MaxBidMicros: 200_000,
		Targeting: &dspv1.Targeting{},
		Creatives: []*dspv1.Creative{{Id: id*10 + 1, Width: 300, Height: 250, Adomain: "shop.example", ImageUrl: "https://c.example/1.png"}},
	}
}

// publish writes a snapshot as docs/decisions/012-snapshot-files.md says.
func publish(t *testing.T, store blob.Store, version uint64, campaigns ...*dspv1.Campaign) {
	t.Helper()
	raw, err := proto.Marshal(&dspv1.Snapshot{Version: version, Campaigns: campaigns})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	data := enc.EncodeAll(raw, nil)
	_ = enc.Close()
	sum := sha256.Sum256(data)
	path := "snapshots/" + jsonNumber(version) + ".pb.zst"
	put(t, store, path, data)
	pointer, err := json.Marshal(map[string]any{"version": version, "path": path, "size": len(data), "sha256": hex.EncodeToString(sum[:])})
	if err != nil {
		t.Fatal(err)
	}
	put(t, store, "snapshots/current.json", pointer)
}

func jsonNumber(v uint64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func put(t *testing.T, store blob.Store, key string, data []byte) {
	t.Helper()
	if err := store.Put(context.Background(), key, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

// brokenStore fails every reading while broken.
type brokenStore struct {
	blob.Store
	mu     sync.Mutex
	broken bool
}

func (s *brokenStore) set(broken bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broken = broken
}

func (s *brokenStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken {
		return nil, errors.New("disk on fire")
	}
	return s.Store.Open(ctx, key)
}

// recorder is an engine that only notes the versions it is given.
type recorder struct {
	mu       sync.Mutex
	versions []uint64
}

func (r *recorder) SetSnapshot(s *dspv1.Snapshot) map[targeting.Reason]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.versions = append(r.versions, s.GetVersion())
	return nil
}

type keeping struct {
	keeper *keeper
	store  *brokenStore
	engine *recorder
	logs   *lockedBuffer
	warmed []uint64
	ready  int
	// freshAtWarm is the freshness seen by the warm-up.
	freshAtWarm bool
}

const (
	every  = 5 * time.Second
	maxAge = 300 * time.Second
)

func newKeeping(t *testing.T) *keeping {
	t.Helper()
	dir, err := blob.NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	k := &keeping{store: &brokenStore{Store: dir}, engine: &recorder{}, logs: &lockedBuffer{}}
	logger := slog.New(slog.NewJSONHandler(k.logs, nil))
	fresh := admission.NewFreshness(time.Now(), maxAge)
	k.keeper = &keeper{
		store: k.store, engine: k.engine, fresh: fresh, now: time.Now, every: every,
		log: logger, errs: obs.NewThrottle(logger),
		warm: func(_ context.Context, s *dspv1.Snapshot) {
			k.warmed = append(k.warmed, s.GetVersion())
			k.freshAtWarm = fresh.Fresh(time.Now())
		},
		ready: func() { k.ready++ },
	}
	return k
}

// start runs the keeper in a synctest bubble until the test ends.
func (k *keeping) start(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		k.keeper.run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
	synctest.Wait()
}

// next passes time and lets the keeper finish what it does.
func next(d time.Duration) {
	<-time.After(d)
	synctest.Wait()
}

func (k *keeping) fresh() bool { return k.keeper.fresh.Fresh(time.Now()) }

func TestKeeperSnapshotAppears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := newKeeping(t)
		k.start(t)
		// No file yet: ready, and nothing to bid with.
		if k.ready != 1 || k.fresh() || k.logs.String() != "" {
			t.Fatal(k.ready, k.fresh(), k.logs.String())
		}
		publish(t, k.store, 7, campaign(1))
		next(every)
		if !k.fresh() || k.keeper.version.Load() != 7 || k.ready != 1 {
			t.Fatal(k.keeper.version.Load())
		}
		// The warm-up runs once, on the first snapshot, before requests see it.
		publish(t, k.store, 8, campaign(1))
		next(every)
		next(every)
		if len(k.warmed) != 1 || k.warmed[0] != 7 || k.freshAtWarm {
			t.Fatal(k.warmed, k.freshAtWarm)
		}
		if got := k.engine.versions; len(got) != 2 || got[1] != 8 || k.keeper.version.Load() != 8 {
			t.Fatal("loaded", got)
		}
	})
}

func TestKeeperBrokenAtStart(t *testing.T) {
	for name, damage := range map[string]func(t *testing.T, k *keeping){
		"pointer": func(t *testing.T, k *keeping) { put(t, k.store, "snapshots/current.json", []byte("{")) },
		"file": func(t *testing.T, k *keeping) {
			publish(t, k.store, 7, campaign(1))
			put(t, k.store, "snapshots/7.pb.zst", []byte("junk"))
		},
		"storage": func(_ *testing.T, k *keeping) { k.store.set(true) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := newKeeping(t)
				damage(t, k)
				k.start(t)
				next(10 * every)
				if k.ready != 0 || k.fresh() || k.logs.String() == "" {
					t.Fatal("ready or silent", k.ready)
				}
				k.store.set(false)
				publish(t, k.store, 9, campaign(1))
				next(every)
				if k.ready != 1 || !k.fresh() {
					t.Fatal("does not recover")
				}
			})
		})
	}
}

func TestKeeperBrokenUpdateKeepsThePrevious(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := newKeeping(t)
		publish(t, k.store, 7, campaign(1))
		k.start(t)
		publish(t, k.store, 8, campaign(1))
		put(t, k.store, "snapshots/8.pb.zst", []byte("junk"))
		next(2 * maxAge)
		// The pointer is read, so the previous snapshot stays fresh.
		if k.keeper.version.Load() != 7 || !k.fresh() || len(k.engine.versions) != 1 {
			t.Fatal(k.keeper.version.Load(), k.fresh())
		}
		if log := k.logs.String(); !strings.Contains(log, "snapshot cannot be loaded") {
			t.Fatal(log)
		}
		publish(t, k.store, 9, campaign(1))
		next(every)
		if k.keeper.version.Load() != 9 {
			t.Fatal("does not recover")
		}
	})
}

func TestKeeperStaleWhenPointerUnread(t *testing.T) {
	for name, damage := range map[string]func(t *testing.T, k *keeping){
		"storage fails":  func(_ *testing.T, k *keeping) { k.store.set(true) },
		"pointer broken": func(t *testing.T, k *keeping) { put(t, k.store, "snapshots/current.json", []byte("[]")) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				k := newKeeping(t)
				publish(t, k.store, 7, campaign(1))
				k.start(t)
				// The age of the file does not matter: it is read again.
				next(3 * maxAge)
				if !k.fresh() {
					t.Fatal("stale although the pointer is read")
				}
				damage(t, k)
				next(maxAge - every)
				if !k.fresh() {
					t.Fatal("stale too early")
				}
				next(2 * every)
				if k.fresh() {
					t.Fatal("still fresh")
				}
				if k.logs.String() == "" {
					t.Fatal("silent")
				}
			})
		})
	}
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
			"DSP_BIDDER_EVENT_URL=http://tracker", "DSP_FILES_DIR=/tmp"})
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
	}
	for name, c := range map[string]struct{ variable, value, want string }{
		"no keys":        {"DSP_TOKEN_KEYS", "", "DSP_TOKEN_KEYS"},
		"no event url":   {"DSP_BIDDER_EVENT_URL", "", "bidder.event_url"},
		"no folder":      {"DSP_FILES_DIR", "/no/such/folder", "files.dir"},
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
	limited := campaign(2)
	limited.Targeting = &dspv1.Targeting{ExchangeIds: []uint32{3}, Regions: []string{"MOW"}}
	s := &dspv1.Snapshot{Campaigns: []*dspv1.Campaign{campaign(1), limited}}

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
