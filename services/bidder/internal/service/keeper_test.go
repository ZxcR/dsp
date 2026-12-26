package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/config"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/obs"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/engine"
	"dsp-lab/services/bidder/internal/httpapi"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/metrics"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/targeting"
	"dsp-lab/services/bidder/internal/updates"
)

const (
	every  = 5 * time.Second
	maxAge = 300 * time.Second
)

// campaign is taken by a request of the region of its number only.
func campaign(id uint32, version uint64, spoil ...func(*dspv1.Campaign)) *dspv1.Campaign {
	c := &dspv1.Campaign{
		Id: id, AdvertiserId: 7, Active: true, Timezone: "UTC", PacingAsap: true, Version: version,
		Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: 100_000_000, MaxBidMicros: 200_000,
		Targeting: &dspv1.Targeting{Regions: []string{fmt.Sprintf("R%d", id)}},
		Creatives: []*dspv1.Creative{{Id: id*10 + 1, Width: 300, Height: 250, Adomain: "shop.example", ImageUrl: "https://c.example/1.png"}},
	}
	for _, f := range spoil {
		f(c)
	}
	return c
}

func paused(id uint32, version uint64) *dspv1.Campaign {
	// As control may send it: stopped, without creatives.
	return &dspv1.Campaign{Id: id, Version: version}
}

func publish(t *testing.T, store blob.Store, s *dspv1.Snapshot) {
	t.Helper()
	raw, err := proto.Marshal(s)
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
	path := fmt.Sprintf("snapshots/%d.pb.zst", s.GetVersion())
	put(t, store, path, data)
	pointer, err := json.Marshal(map[string]any{
		"version": s.GetVersion(), "path": path, "size": len(data), "sha256": hex.EncodeToString(sum[:]),
	})
	if err != nil {
		t.Fatal(err)
	}
	put(t, store, "snapshots/current.json", pointer)
}

func put(t *testing.T, store blob.Store, key string, data []byte) {
	t.Helper()
	if err := store.Put(context.Background(), key, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

func snap(version uint64, next int64, campaigns ...*dspv1.Campaign) *dspv1.Snapshot {
	return &dspv1.Snapshot{
		Version: version, Campaigns: campaigns,
		Offsets: []*dspv1.PartitionOffset{{Partition: 0, NextOffset: next}},
	}
}

// testStore fails every reading while broken, and holds the next reading of a
// key until it is released.
type testStore struct {
	blob.Store
	mu      sync.Mutex
	broken  bool
	holdKey string
	held    chan struct{}
}

func (s *testStore) set(broken bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broken = broken
}

func (s *testStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	broken, hold := s.broken, chan struct{}(nil)
	if key == s.holdKey {
		hold, s.holdKey = s.held, ""
	}
	s.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if broken {
		return nil, errors.New("disk on fire")
	}
	return s.Store.Open(ctx, key)
}

// testEngine is the real engine, held where a test says.
type testEngine struct {
	*engine.Engine
	// during runs in the middle of a build, once the campaigns are chosen;
	// before the swap of the index and after it.
	during, after func()

	mu    sync.Mutex
	sizes []int // campaigns of each index
}

// builds returns the campaigns of each index built so far.
func (e *testEngine) builds() []int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.sizes)
}

func (e *testEngine) SetCampaigns(version uint64, campaigns []*dspv1.Campaign,
	stop func(uint32) *atomic.Bool,
) map[targeting.Reason]int {
	e.mu.Lock()
	e.sizes = append(e.sizes, len(campaigns))
	e.mu.Unlock()
	skipped := e.Engine.SetCampaigns(version, campaigns, func(id uint32) *atomic.Bool {
		if f := e.during; f != nil {
			e.during = nil
			f()
		}
		return stop(id)
	})
	if f := e.after; f != nil {
		e.after = nil
		f()
	}
	return skipped
}

// testReader is the topic: the test hands the messages over itself.
type testReader struct {
	offsets  map[int32]int64
	handle   kafka.Handler
	caughtUp chan struct{}
	fail     chan error
	running  atomic.Bool
}

func (r *testReader) Run(ctx context.Context) error {
	r.running.Store(true)
	defer r.running.Store(false)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-r.fail:
		return err
	}
}

func (r *testReader) CaughtUp() <-chan struct{} { return r.caughtUp }

type bidder struct {
	t        *testing.T
	keeper   *keeper
	store    *testStore
	engine   *testEngine
	gate     *admission.Gate
	handler  *httpapi.Handler
	metrics  *metrics.Metrics
	logs     *lockedBuffer
	readers  []*testReader
	registry *prometheus.Registry
	offset   int64 // of the next message

	warmed []int
	ready  int
	// freshAtWarm is the freshness seen by the warm-up.
	freshAtWarm bool
}

func newBidder(t *testing.T) *bidder {
	t.Helper()
	dir, err := blob.NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	b := &bidder{t: t, store: &testStore{Store: dir, held: make(chan struct{})}, logs: &lockedBuffer{}}
	logger := slog.New(slog.NewJSONHandler(b.logs, nil))
	errs := obs.NewThrottle(logger)

	keys, err := token.ParseKeys("1:" + strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	builder, err := openrtb.NewBuilder(keys, "http://tracker", 60)
	if err != nil {
		t.Fatal(err)
	}
	clock, err := bizclock.New(time.Now, bizclock.Settings{})
	if err != nil {
		t.Fatal(err)
	}
	core, err := engine.New(engine.Options{
		Now: time.Now, Clock: clock, Shares: lease.Stub{}, Builder: builder,
		ProfileTimeout: 10 * time.Millisecond, MaxCandidates: 100, TopK: 10, ShadingGrid: 4, GlobalMaxBidMicros: 5_000_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	b.engine = &testEngine{Engine: core}
	fresh := admission.NewFreshness(time.Now(), maxAge)
	b.gate = admission.NewGate(fresh, 100, time.Hour)
	b.registry = prometheus.NewRegistry()
	b.metrics = metrics.New(b.registry, []string{"x"}, metrics.Gauges{})
	b.handler = httpapi.New(httpapi.Options{
		Now: time.Now, Engine: core, Gate: b.gate, Metrics: b.metrics, Errors: errs,
		Exchanges:   []config.Exchange{{ID: 1, Name: "x", Enabled: true, Currency: "RUB", DefaultAuctionType: 2}},
		MaxImps:     1,
		TmaxDefault: 100 * time.Millisecond,
	})
	b.keeper = &keeper{
		store: b.store, engine: b.engine, now: time.Now, every: every, log: logger, errs: errs,
		rebuilt: b.metrics.Rebuild, applied: b.metrics.ApplyRebuild,
		newReader: func(offsets map[int32]int64, handle kafka.Handler) (topicReader, error) {
			r := &testReader{offsets: offsets, handle: handle, caughtUp: make(chan struct{}), fail: make(chan error, 1)}
			b.readers = append(b.readers, r)
			return r, nil
		},
		warm: func(_ context.Context, s *dspv1.Snapshot) {
			b.warmed = append(b.warmed, len(s.GetCampaigns()))
			b.freshAtWarm = fresh.Fresh(time.Now())
		},
		ready: func() { b.ready++ },
	}
	b.keeper.state = updates.New(updates.Options{
		Now: time.Now, Fresh: fresh, Kill: &b.gate.Kill, Partitions: 1, Errors: errs,
		Metrics: updates.Metrics{
			SkippedVersion: b.metrics.SkippedVersion, SkippedSnapshot: b.metrics.SkippedSnapshot,
			Unknown: b.metrics.UpdatesUnknown, PauseSeconds: b.metrics.ApplyPause,
		},
	})
	return b
}

// start runs the keeper in a synctest bubble until the test ends.
func (b *bidder) start() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.keeper.run(ctx)
	}()
	b.t.Cleanup(func() {
		cancel()
		<-done
		for _, r := range b.readers {
			if r.running.Load() {
				b.t.Error("a reader runs on after the keeper")
			}
		}
	})
	synctest.Wait()
}

// next passes time and lets the keeper finish what it does.
func next(d time.Duration) {
	<-time.After(d)
	synctest.Wait()
}

func (b *bidder) reader() *testReader {
	b.t.Helper()
	if len(b.readers) == 0 {
		b.t.Fatal("no reader was started; log: " + b.logs.String())
	}
	return b.readers[len(b.readers)-1]
}

func (b *bidder) caughtUp() {
	close(b.reader().caughtUp)
	synctest.Wait()
}

// deliver hands a message of a partition to the bidder at an offset.
func (b *bidder) deliver(partition int32, offset int64, value []byte) {
	b.t.Helper()
	m := kafka.Message{Partition: partition, Offset: offset, Value: value}
	if err := b.reader().handle(context.Background(), []kafka.Message{m}); err != nil {
		b.t.Fatal(err)
	}
}

func (b *bidder) send(partition int32, u *dspv1.CampaignUpdate) {
	b.t.Helper()
	value, err := proto.Marshal(u)
	if err != nil {
		b.t.Fatal(err)
	}
	b.offset++
	b.deliver(partition, b.offset, value)
}

func (b *bidder) upsert(c *dspv1.Campaign) {
	b.t.Helper()
	b.send(0, &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: c}})
}

func (b *bidder) heartbeat(partition int32, age time.Duration) {
	b.t.Helper()
	b.send(partition, &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Heartbeat{
		Heartbeat: &dspv1.Heartbeat{AtMs: time.Now().Add(-age).UnixMilli()},
	}})
}

func (b *bidder) kill(on bool, version uint64) {
	b.t.Helper()
	b.send(0, &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_KillSwitch{
		KillSwitch: &dspv1.KillSwitch{On: on, Version: version},
	}})
}

// ask sends a request that only the campaign of this number takes, through the
// admission, and returns the response body, empty without a bid.
func (b *bidder) ask(id uint32) string {
	b.t.Helper()
	body := fmt.Sprintf(`{"id":"r","imp":[{"id":"1","banner":{"w":300,"h":250}}],"device":{"geo":{"region":"R%d"}}}`, id)
	req := httptest.NewRequest(http.MethodPost, "/openrtb/x", strings.NewReader(body))
	res := httptest.NewRecorder()
	b.handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK && res.Code != http.StatusNoContent {
		b.t.Fatal(res.Code)
	}
	return res.Body.String()
}

// indexed tells whether the index in use would bid for the campaign, past the
// admission.
func (b *bidder) indexed(id uint32) bool {
	b.t.Helper()
	body := fmt.Sprintf(`{"id":"r","imp":[{"id":"1","banner":{"w":300,"h":250}}],"device":{"geo":{"region":"R%d"}}}`, id)
	return b.handler.Warm(context.Background(), "x", strings.NewReader(body), "") == http.StatusOK
}

// bidding returns which of the campaigns 1..n bid.
func (b *bidder) bidding(n uint32) string {
	b.t.Helper()
	var out []string
	for id := uint32(1); id <= n; id++ {
		if body := b.ask(id); body != "" {
			if !strings.Contains(body, `"cid":"`+strconv.Itoa(int(id))+`"`) {
				b.t.Fatal("another campaign", id, body)
			}
			out = append(out, strconv.Itoa(int(id)))
		}
	}
	return strings.Join(out, " ")
}

func (b *bidder) want(n uint32, bidding string) {
	b.t.Helper()
	if got := b.bidding(n); got != bidding {
		b.t.Fatalf("bidding: %q, want %q", got, bidding)
	}
}

// refusals is the count of a reason of requests without bids.
func (b *bidder) refusals(reason openrtb.Reason) float64 {
	b.t.Helper()
	var m dto.Metric
	families, err := b.registry.Gather()
	if err != nil {
		b.t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "bidder_nobid_total" {
			continue
		}
		for _, one := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range one.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["exchange"] == "x" && labels["reason"] == string(reason) {
				m.Counter = one.GetCounter()
			}
		}
	}
	return m.GetCounter().GetValue()
}

func counted(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

// running is a bidder on a snapshot of version 1 from offset 100, caught up and
// with a heartbeat.
func running(t *testing.T, campaigns ...*dspv1.Campaign) *bidder {
	t.Helper()
	b := newBidder(t)
	b.offset = 100
	publish(t, b.store, snap(1, 101, campaigns...))
	b.start()
	b.heartbeat(0, 0)
	b.caughtUp()
	return b
}

func TestStartFromSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBidder(t)
		b.start()
		// No file yet: ready, and nothing to bid with.
		if b.ready != 1 || b.logs.String() != "" || len(b.readers) != 0 {
			t.Fatal(b.ready, b.logs.String())
		}
		b.want(1, "")

		b = newBidder(t)
		publish(t, b.store, snap(7, 42, campaign(1, 1), campaign(2, 1)))
		b.start()
		if got := b.reader().offsets; len(got) != 1 || got[0] != 42 {
			t.Fatal("offsets", got)
		}
		// A fresh heartbeat is not enough: the unread rest may hold a pause.
		b.offset = 42
		b.heartbeat(0, 0)
		if b.ready != 0 || b.bidding(2) != "" {
			t.Fatal("ready or bidding before the end of the topic")
		}
		if b.refusals(admission.StaleSnapshot) != 2 {
			t.Fatal("not stale_snapshot")
		}
		b.upsert(paused(2, 2))
		b.caughtUp()
		if b.ready != 1 || b.keeper.version.Load() != 7 || len(b.warmed) != 1 || b.warmed[0] != 1 || b.freshAtWarm {
			t.Fatal(b.ready, b.keeper.version.Load(), b.warmed, b.freshAtWarm)
		}
		b.want(2, "1")
		// The warm-up runs once.
		publish(t, b.store, snap(8, 50, campaign(1, 1)))
		next(every)
		if len(b.warmed) != 1 || b.keeper.version.Load() != 8 {
			t.Fatal(b.warmed, b.keeper.version.Load())
		}
	})
}

func TestBrokenSnapshot(t *testing.T) {
	for name, damage := range map[string]func(b *bidder){
		"pointer": func(b *bidder) { put(b.t, b.store, "snapshots/current.json", []byte("{")) },
		"file": func(b *bidder) {
			publish(b.t, b.store, snap(7, 0, campaign(1, 1)))
			put(b.t, b.store, "snapshots/7.pb.zst", []byte("junk"))
		},
		"storage": func(b *bidder) { b.store.set(true) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBidder(t)
				damage(b)
				b.start()
				next(10 * every)
				if b.ready != 0 || len(b.readers) != 0 || b.logs.String() == "" {
					t.Fatal("ready or silent", b.ready)
				}
				b.store.set(false)
				publish(t, b.store, snap(9, 0, campaign(1, 1)))
				next(every)
				b.caughtUp()
				if b.ready != 1 {
					t.Fatal("does not recover")
				}
			})
		})
	}
}

// A broken snapshot later on changes nothing: the topic keeps the campaigns in
// work current.
func TestBrokenLaterSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1))
		publish(t, b.store, snap(2, 101, campaign(1, 1)))
		put(t, b.store, "snapshots/2.pb.zst", []byte("junk"))
		next(every)
		b.heartbeat(0, 0)
		b.want(1, "1")
		if b.keeper.version.Load() != 1 || !strings.Contains(b.logs.String(), "snapshot cannot be loaded") {
			t.Fatal(b.logs.String())
		}
		publish(t, b.store, snap(2, 101, campaign(1, 1), campaign(2, 1)))
		next(every)
		b.want(2, "1 2")
	})
}

// hungStore does not answer the first reading until its context ends.
type hungStore struct {
	blob.Store
	hung atomic.Bool
}

func (s *hungStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.hung.CompareAndSwap(true, false) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Store.Open(ctx, key)
}

func TestKeeperBoundsOneReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBidder(t)
		publish(t, b.store, snap(7, 0, campaign(1, 1)))
		store := &hungStore{Store: b.store}
		store.hung.Store(true)
		b.keeper.store = store
		b.start()
		next(readTimeout - time.Second)
		if len(b.readers) != 0 || b.logs.String() != "" {
			t.Fatal("the reading ended early", b.logs.String())
		}
		next(time.Second + every)
		if len(b.readers) != 1 || !strings.Contains(b.logs.String(), "cannot be read") {
			t.Fatal("the polling does not go on:", b.logs.String())
		}
	})
}

func TestEditsAndVersions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 5))
		price := func(id uint32, version uint64, micros int64) *dspv1.Campaign {
			return campaign(id, version, func(c *dspv1.Campaign) { c.GoalPriceMicros = micros })
		}
		is := func(want string) {
			t.Helper()
			if body := b.ask(1); !strings.Contains(body, `"price":`+want+",") {
				t.Fatal("want", want, "got", body)
			}
		}
		is("100")
		// A new campaign and a new price wait for the next build.
		b.upsert(price(1, 6, 150_000_000))
		b.upsert(campaign(2, 1))
		is("100")
		b.want(2, "1")
		next(every)
		is("150")
		b.want(2, "1 2")

		// An old version and a repeat change nothing and start no build.
		builds := len(b.engine.builds())
		b.upsert(price(1, 5, 70_000_000))
		b.upsert(price(1, 6, 70_000_000))
		b.upsert(paused(1, 4))
		next(3 * every)
		is("150")
		if len(b.engine.builds()) != builds || counted(t, b.metrics.SkippedVersion) != 3 {
			t.Fatal(b.engine.builds(), counted(t, b.metrics.SkippedVersion))
		}

		// A pause acts at once, with no build.
		b.upsert(paused(2, 3))
		b.want(2, "1")
		if known, stopped := b.keeper.state.Counts(); known != 2 || stopped != 1 {
			t.Fatal(known, stopped)
		}
		// An edit builds the index without it; it stays known.
		b.upsert(price(1, 7, 150_000_000))
		next(every)
		if b.engine.builds()[len(b.engine.builds())-1] != 1 {
			t.Fatal(b.engine.builds())
		}
		b.upsert(campaign(2, 2)) // older than the pause, and not in the index
		b.upsert(campaign(2, 3))
		next(2 * every)
		b.want(2, "1")
		// A resume comes with the next build, not before.
		b.upsert(campaign(2, 4))
		b.want(2, "1")
		next(every)
		b.want(2, "1 2")
		// And it can be stopped again.
		b.upsert(paused(2, 5))
		b.want(2, "1")
		// Resumed before any build: the index in use, which still has the
		// campaign, goes on refusing it, as its fields may be the old ones.
		b.upsert(paused(1, 8))
		b.upsert(campaign(1, 9))
		b.want(2, "")
		next(every)
		b.want(2, "1")
		// A campaign that was never seen stays stopped as well.
		b.upsert(paused(3, 2))
		b.upsert(campaign(3, 1))
		next(every)
		b.want(3, "1")
	})
}

// Builds are at least an interval apart however often the edits come.
func TestBuildsAreSpaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1))
		start, built := time.Now(), []time.Duration{}
		var last int
		for v := uint64(2); time.Since(start) < 4*every; v++ {
			b.upsert(campaign(1, v))
			next(every / 25)
			if n := len(b.engine.builds()); n != last {
				built, last = append(built, time.Since(start)), n
			}
		}
		if len(built) < 4 || len(built) > 6 {
			t.Fatal(built)
		}
		for i := 2; i < len(built); i++ {
			if d := built[i] - built[i-1]; d < every || d > every+every/25 {
				t.Fatal(built)
			}
		}
	})
}

func TestUnknownMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1))
		b.deliver(0, 200, nil)
		b.deliver(0, 201, []byte{})
		for _, u := range []*dspv1.CampaignUpdate{
			{Update: &dspv1.CampaignUpdate_DeleteCampaignId{DeleteCampaignId: 1}},
			{Update: &dspv1.CampaignUpdate_Segment{Segment: &dspv1.Segment{Id: 1}}},
			{Update: &dspv1.CampaignUpdate_SegmentUpload{SegmentUpload: &dspv1.SegmentUpload{Id: 1}}},
		} {
			b.send(0, u)
		}
		if n := counted(t, b.metrics.UpdatesUnknown); n != 0 {
			t.Fatal("foreign kinds are not faults", n)
		}
		b.deliver(0, 300, []byte("\xff\xff secret"))
		b.deliver(0, 301, []byte{0xf8, 0x06, 0x01}) // a field of a later version
		b.upsert(campaign(0, 9))
		if n := counted(t, b.metrics.UpdatesUnknown); n != 3 {
			t.Fatal(n)
		}
		if log := b.logs.String(); !strings.Contains(log, "cannot be understood") || strings.Contains(log, "secret") {
			t.Fatal(log)
		}
		next(every)
		b.want(1, "1") // and the reading goes on
		b.upsert(paused(1, 2))
		b.want(1, "")
	})
}

// A new snapshot while the bidder runs (docs/decisions/017, 3).
func TestNewSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1), campaign(2, 1), campaign(6, 1))
		b.offset = 200
		b.upsert(campaign(3, 1)) // offset 201: after the new snapshot
		b.upsert(campaign(2, 5)) // 202
		b.upsert(paused(6, 7))   // 203
		next(every)
		b.want(6, "1 2 3")

		// From offset 201: without 1, which was archived, and 3, which came
		// after; with 4, a campaign that was to start later; 2 and 6 as they
		// were before the last messages.
		publish(t, b.store, snap(2, 201, campaign(2, 4), campaign(4, 1), campaign(6, 1), campaign(4, 1)))
		next(every)
		b.want(6, "2 3 4")
		if b.keeper.skipped.Load() != 1 { // the campaign listed twice
			t.Fatal(b.keeper.skipped.Load())
		}
		// The reader is behind the snapshot: what is before offset 201 is
		// in it, also for a campaign that it does not have.
		value, _ := proto.Marshal(&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: campaign(1, 2)}})
		b.deliver(0, 150, value)
		value, _ = proto.Marshal(&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: campaign(5, 1)}})
		b.deliver(0, 151, value)
		next(every)
		b.want(6, "2 3 4")
		if counted(t, b.metrics.SkippedSnapshot) != 2 {
			t.Fatal(counted(t, b.metrics.SkippedSnapshot))
		}
		// The version of a skipped message is remembered: a repeat of an older
		// one after the offset does not bring the campaign back.
		b.upsert(campaign(1, 2))
		next(every)
		b.want(6, "2 3 4")
		// A stop before the offset, newer than all that is known, acts at once.
		value, _ = proto.Marshal(&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: paused(4, 2)}})
		b.deliver(0, 152, value)
		b.want(6, "2 3")
		// A later snapshot without what came before it: 3 leaves the index,
		// and returns with a snapshot that has it.
		publish(t, b.store, snap(3, 400, campaign(2, 5)))
		next(every)
		b.want(6, "2")
		publish(t, b.store, snap(4, 400, campaign(2, 5), campaign(3, 1), campaign(4, 1)))
		next(every)
		b.want(6, "2 3") // 4 was stopped with version 2
	})
}

// The bidder that started without a snapshot takes the first one that appears:
// "make up", then "make seed".
func TestSnapshotAppears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBidder(t)
		b.start()
		next(3 * every)
		if b.ready != 1 || len(b.readers) != 0 || b.ask(1) != "" {
			t.Fatal("before the snapshot", b.ready, len(b.readers))
		}
		publish(t, b.store, snap(1, 101, campaign(1, 1)))
		next(every)
		b.offset = 100
		b.heartbeat(0, 0)
		b.caughtUp()
		b.want(1, "1")
		if b.ready != 1 || b.keeper.version.Load() != 1 || len(b.warmed) != 1 {
			t.Fatal(b.ready, b.keeper.version.Load(), b.warmed)
		}
	})
}

// A load that took longer than the interval is not followed by a build at once.
func TestBuildsAreSpacedAfterALongLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1))
		b.store.mu.Lock()
		b.store.holdKey = "snapshots/2.pb.zst"
		b.store.mu.Unlock()
		publish(t, b.store, snap(2, 101, campaign(1, 1)))
		next(3 * every)
		// An edit that comes while the loaded snapshot is being indexed waits
		// for the next interval like any other.
		builds := len(b.engine.builds()) + 1
		b.engine.during = func() { b.upsert(campaign(1, 2)) }
		b.store.held <- struct{}{}
		synctest.Wait()
		next(every - time.Millisecond)
		if len(b.engine.builds()) != builds {
			t.Fatal("built again within the interval", b.engine.builds())
		}
		next(time.Millisecond)
		if len(b.engine.builds()) != builds+1 {
			t.Fatal("not built", b.engine.builds())
		}
	})
}

// A new snapshot without a campaign stops it in the index in use: after a reset
// that index lives until the new topic is read to its end.
func TestDroppedCampaignIsStoppedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 10), campaign(2, 10))
		b.reader().fail <- kafka.ErrLogReset
		synctest.Wait()
		// 1 was paused: the new snapshot does not list it.
		publish(t, b.store, snap(2, 3, campaign(2, 1)))
		next(every)
		if b.indexed(1) || !b.indexed(2) {
			t.Fatal("in the index in use", b.indexed(1), b.indexed(2))
		}
		b.offset = 3
		b.heartbeat(0, 0)
		b.caughtUp()
		b.want(2, "2")
		// It comes back with a snapshot that lists it.
		publish(t, b.store, snap(3, 4, campaign(1, 2), campaign(2, 1)))
		next(every)
		b.want(2, "1 2")
	})
}

// A pause that comes while the next snapshot is loaded or the next index is
// built is not lost when the index is swapped in.
func TestPauseDuringBuild(t *testing.T) {
	// each point holds the keeper there, runs pause and lets it go on.
	for name, point := range map[string]func(b *bidder, pause func()){
		"while the snapshot is read": func(b *bidder, pause func()) {
			b.store.mu.Lock()
			b.store.holdKey = "snapshots/2.pb.zst"
			b.store.mu.Unlock()
			publish(b.t, b.store, snap(2, 101, campaign(1, 1), campaign(2, 1), campaign(3, 1)))
			next(every)
			pause()
			b.store.held <- struct{}{}
			synctest.Wait()
		},
		"during the build": func(b *bidder, pause func()) {
			b.engine.during = pause
			publish(b.t, b.store, snap(2, 101, campaign(1, 1), campaign(2, 1), campaign(3, 1)))
			next(every)
		},
		"after the swap": func(b *bidder, pause func()) {
			b.engine.after = pause
			publish(b.t, b.store, snap(2, 101, campaign(1, 1), campaign(2, 1), campaign(3, 1)))
			next(every)
		},
		"during the build of an edit": func(b *bidder, pause func()) {
			b.engine.during = pause
			b.upsert(campaign(1, 2))
			b.upsert(campaign(2, 1))
			b.upsert(campaign(3, 1))
			next(every)
		},
		"during the build of a resume": func(b *bidder, pause func()) {
			b.upsert(paused(1, 2))
			b.engine.during = pause
			b.upsert(campaign(1, 3))
			next(every)
		},
		"during the first build": func(b *bidder, pause func()) {
			b.engine.during = pause
			b.reader().fail <- kafka.ErrLogReset
			synctest.Wait()
			publish(b.t, b.store, snap(2, 101, campaign(1, 1), campaign(2, 1), campaign(3, 1)))
			next(every)
			b.heartbeat(0, 0)
			b.caughtUp()
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := running(t, campaign(1, 1), campaign(2, 1))
				done := false
				point(b, func() {
					done = true
					b.upsert(paused(1, 9))
					// At once, also in the index in use while another is
					// being built.
					if b.indexed(1) {
						t.Error("the index in use bids for a paused campaign")
					}
				})
				if !done {
					t.Fatal("the point was not reached")
				}
				if body := b.ask(1); body != "" {
					t.Fatal("a paused campaign bids", body)
				}
				next(3 * every)
				if b.ask(1) != "" || b.ask(2) == "" {
					t.Fatal(b.bidding(3))
				}
			})
		})
	}
}

func TestHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1))
		b.want(1, "1")
		next(maxAge)
		b.want(1, "1")
		next(time.Millisecond)
		b.want(1, "")
		if b.refusals(admission.StaleSnapshot) != 1 {
			t.Fatal("not stale_snapshot")
		}
		// The pointer of a snapshot confirms nothing.
		publish(t, b.store, snap(2, 101, campaign(1, 1)))
		next(every)
		b.want(1, "")
		b.heartbeat(0, 0)
		b.want(1, "1")
		// The age counts from at_ms: an old one is old.
		b.heartbeat(0, maxAge+time.Second)
		b.want(1, "")
		// One from the future counts as sent when it came.
		b.heartbeat(0, -24*time.Hour)
		b.want(1, "1")
		next(maxAge + time.Second)
		b.want(1, "")
		// Nonsense times neither panic nor pass for fresh.
		b.send(0, &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Heartbeat{Heartbeat: &dspv1.Heartbeat{AtMs: -1 << 62}}})
		b.want(1, "")
	})
}

// The partition that is behind most counts: a pause may wait in it.
func TestOnePartitionLags(t *testing.T) {
	for name, offsets := range map[string][]*dspv1.PartitionOffset{
		"by the snapshot": {{Partition: 0}, {Partition: 1}, {Partition: 2}},
		"by the settings": nil,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBidder(t)
				b.keeper.state = updates.New(updates.Options{
					Now: time.Now, Fresh: b.gate.Snapshot, Kill: &b.gate.Kill, Partitions: 3,
					Errors: b.keeper.errs, Metrics: updates.Metrics{Unknown: b.metrics.UpdatesUnknown},
				})
				publish(t, b.store, &dspv1.Snapshot{Version: 1, Campaigns: []*dspv1.Campaign{campaign(1, 1)}, Offsets: offsets})
				b.start()
				b.caughtUp()
				b.heartbeat(0, 0)
				b.heartbeat(1, 0)
				b.want(1, "") // one partition without a heartbeat
				b.heartbeat(2, 0)
				b.want(1, "1")
				next(maxAge - time.Second)
				b.heartbeat(0, 0)
				b.heartbeat(2, 0)
				b.want(1, "1")
				next(2 * time.Second)
				b.want(1, "")
				b.heartbeat(1, 0)
				b.want(1, "1")
			})
		})
	}
}

func TestKillSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBidder(t)
		s := snap(1, 0, campaign(1, 1))
		s.KillSwitch = &dspv1.KillSwitch{On: true, Version: 3}
		publish(t, b.store, s)
		b.start()
		// A release read before the end of the topic waits: a later message
		// may turn it on again.
		b.kill(false, 4)
		if !b.gate.Kill.Load() {
			t.Fatal("released before the end of the topic")
		}
		b.kill(true, 5)
		b.heartbeat(0, 0)
		b.caughtUp()
		b.want(1, "")
		if b.refusals(admission.KillSwitch) != 1 {
			t.Fatal("not kill_switch")
		}
		b.kill(false, 4) // old
		b.kill(false, 5) // a repeat
		b.want(1, "")
		b.kill(false, 6)
		b.want(1, "1")
		// A snapshot with an older state does not bring it back, one with a
		// newer state turns it on at once.
		publish(t, b.store, &dspv1.Snapshot{
			Version: 2, Campaigns: s.Campaigns, Offsets: s.Offsets, KillSwitch: &dspv1.KillSwitch{On: true, Version: 5},
		})
		next(every)
		b.want(1, "1")
		publish(t, b.store, &dspv1.Snapshot{
			Version: 3, Campaigns: s.Campaigns, Offsets: s.Offsets, KillSwitch: &dspv1.KillSwitch{On: true, Version: 7},
		})
		next(every)
		b.want(1, "")
	})
}

func TestTopicReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 10), campaign(2, 10))
		b.upsert(paused(2, 11))
		b.want(2, "1")
		old := b.reader()
		old.fail <- fmt.Errorf("partition 0: %w", kafka.ErrLogReset)
		synctest.Wait()
		// No bids at once: no pause and no kill switch could be seen now.
		b.want(2, "")
		if b.refusals(admission.StaleSnapshot) == 0 {
			t.Fatal("not stale_snapshot")
		}
		// The same snapshot is of no use: a newer one is waited for.
		next(10 * every)
		if len(b.readers) != 1 || old.running.Load() || !strings.Contains(b.logs.String(), "after the reset") {
			t.Fatal(len(b.readers), b.logs.String())
		}

		// The versions start over, and so do the offsets.
		publish(t, b.store, snap(2, 3, campaign(1, 1), campaign(2, 1)))
		next(every)
		if len(b.readers) != 2 || b.reader().offsets[0] != 3 {
			t.Fatal(len(b.readers))
		}
		b.want(2, "") // not before the end of the new topic
		b.caughtUp()
		// The heartbeat of the old topic is forgotten with the rest.
		b.want(2, "")
		b.offset = 3
		b.heartbeat(0, 0)
		b.want(2, "1 2")
		b.upsert(campaign(3, 1))
		next(every)
		b.want(3, "1 2 3")
		if b.ready != 1 || len(b.warmed) != 1 {
			t.Fatal(b.ready, b.warmed)
		}
	})
}

// After a reset the old index is still there, though not bid from: a stop read
// from the new topic acts on it too.
func TestStopDuringResync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 10), campaign(2, 10))
		b.reader().fail <- kafka.ErrLogReset
		synctest.Wait()
		publish(t, b.store, snap(2, 3, campaign(1, 1), campaign(2, 1)))
		next(every)
		if !b.indexed(1) || !b.indexed(2) {
			t.Fatal("the index in use is gone")
		}
		b.offset = 3
		b.upsert(paused(1, 2))
		if b.indexed(1) || !b.indexed(2) {
			t.Fatal(b.indexed(1), b.indexed(2))
		}
		// A heartbeat of the new topic is not enough before its end.
		b.heartbeat(0, 0)
		b.want(2, "")
		b.kill(true, 1)
		b.want(2, "")
		if b.refusals(admission.KillSwitch) != 2 {
			t.Fatal("not kill_switch")
		}
	})
}

// A snapshot taken before the reset was told of may be from before the reset,
// with the pauses and the kill switch of then: none of those is taken again.
func TestOlderSnapshotsAfterReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 10), campaign(2, 10))
		publish(t, b.store, snap(2, 3, campaign(1, 10), campaign(2, 10)))
		next(every)
		b.offset = 3
		b.upsert(paused(1, 11))
		b.kill(true, 1)
		b.reader().fail <- kafka.ErrLogReset
		next(3 * every) // the pointer still names snapshot 2
		if len(b.readers) != 1 || !b.gate.Kill.Load() {
			t.Fatal("taken again", len(b.readers), b.gate.Kill.Load())
		}
		publish(t, b.store, snap(1, 0, campaign(1, 10))) // nor an older one
		next(3 * every)
		if len(b.readers) != 1 {
			t.Fatal("an older snapshot is taken", len(b.readers))
		}
		publish(t, b.store, snap(3, 3, campaign(2, 1)))
		next(every)
		if len(b.readers) != 2 || b.reader().offsets[0] != 3 {
			t.Fatal(len(b.readers))
		}
		// A reader that fails at once again waits for yet another one.
		b.reader().fail <- kafka.ErrLogReset
		next(3 * every)
		if len(b.readers) != 2 {
			t.Fatal(len(b.readers))
		}
	})
}

// A snapshot after the reset without a kill switch says that it was never
// touched: it is released once the new topic is read to its end, not before.
func TestKillSwitchAcrossReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 1))
		b.kill(true, 5)
		b.reader().fail <- kafka.ErrLogReset
		synctest.Wait()
		publish(t, b.store, snap(2, 3, campaign(1, 1)))
		next(every)
		b.want(1, "")
		if !b.gate.Kill.Load() || b.refusals(admission.KillSwitch) != 1 {
			t.Fatal("released before the end of the topic")
		}
		b.offset = 3
		b.heartbeat(0, 0)
		b.caughtUp()
		b.want(1, "1")
	})
}

// A newer version that the index refuses does not leave the older one bidding.
func TestRefusedVersionDoesNotBid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := running(t, campaign(1, 10), campaign(2, 10))
		b.upsert(campaign(1, 11, func(c *dspv1.Campaign) { c.Timezone = "Nowhere/City" }))
		next(every)
		b.want(2, "2")
		if b.keeper.skipped.Load() != 1 {
			t.Fatal(b.keeper.skipped.Load())
		}
	})
}

// The admin server answers while the program is being put together: metrics
// collected right after any of them is registered must not fail.
func TestMetricsAreReadableAsTheyAreRegistered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fresh := admission.NewFreshness(time.Now(), maxAge)
		k := &keeper{now: time.Now}
		reg := &scraped{Registry: prometheus.NewRegistry(), t: t}
		k.measure(measures{
			reg: reg, exchanges: []string{"x"}, gate: admission.NewGate(fresh, 1, time.Second), fresh: fresh,
			errs: obs.NewThrottle(slog.New(slog.DiscardHandler)), partitions: 1,
		})
		if reg.scrapes == 0 {
			t.Fatal("nothing was registered")
		}
	})
}

// scraped is a registry that is collected after every registration.
type scraped struct {
	*prometheus.Registry
	t       *testing.T
	scrapes int
}

func (s *scraped) scrape() {
	s.scrapes++
	if _, err := s.Gather(); err != nil {
		s.t.Fatal(err)
	}
}

func (s *scraped) Register(c prometheus.Collector) error {
	defer s.scrape()
	return s.Registry.Register(c)
}

func (s *scraped) MustRegister(cs ...prometheus.Collector) {
	defer s.scrape()
	s.Registry.MustRegister(cs...)
}
