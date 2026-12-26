package publish_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/publish"
	"dsp-lab/services/control/internal/snapshot"
)

// update rewrites the shared sample of testdata/contracts.
var update = flag.Bool("update", false, "rewrite the sample snapshot")

type files struct {
	dir   string
	store *blob.Dir
}

func newFiles(t *testing.T) files {
	t.Helper()
	f := files{dir: t.TempDir()}
	var err error
	if f.store, err = blob.NewDir(f.dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.store.Close() })
	return f
}

type pointer struct {
	Version uint64 `json:"version"`
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

// load reads the current snapshot the way decision 012 tells a reader to.
func load(t *testing.T, dir string) *dspv1.Snapshot {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "snapshots/current.json"))
	if err != nil {
		t.Fatal(err)
	}
	var p pointer
	if err := json.Unmarshal(data, &p, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if p.Path != fmt.Sprintf("snapshots/%d.pb.zst", p.Version) {
		t.Fatalf("path %q of version %d", p.Path, p.Version)
	}
	file, err := os.ReadFile(filepath.Join(dir, p.Path))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(file)
	if int64(len(file)) != p.Size || hex.EncodeToString(sum[:]) != p.SHA256 {
		t.Fatal("size or sum differ from the pointer")
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	raw, err := decoder.DecodeAll(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &dspv1.Snapshot{}
	if err := proto.Unmarshal(raw, s); err != nil {
		t.Fatal(err)
	}
	if s.Version != p.Version {
		t.Fatalf("version %d in the file, %d in the pointer", s.Version, p.Version)
	}
	return s
}

func (s *stand) writer(f files, settings bizclock.Settings, changes ...func(*snapshot.Options)) (
	*snapshot.Writer, *prometheus.Registry,
) {
	s.t.Helper()
	business, err := bizclock.New(time.Now, settings)
	if err != nil {
		s.t.Fatal(err)
	}
	metrics := prometheus.NewRegistry()
	quiet := slog.New(slog.DiscardHandler)
	o := snapshot.Options{
		Pool: s.pool, Files: f.store, Brokers: brokers, Interval: time.Hour, Retry: 100 * time.Millisecond,
		Now: time.Now, Business: business, Log: quiet, Errors: obs.NewThrottle(quiet), Metrics: metrics,
	}
	for _, c := range changes {
		c(&o)
	}
	w, err := snapshot.New(o)
	if err != nil {
		s.t.Fatal(err)
	}
	return w, metrics
}

func leading(context.Context) error { return nil }

func write(t *testing.T, w *snapshot.Writer) {
	t.Helper()
	if err := w.Write(t.Context(), leading); err != nil {
		t.Fatal(err)
	}
}

func byID(s *dspv1.Snapshot) map[uint32]*dspv1.Campaign {
	out := map[uint32]*dspv1.Campaign{}
	for _, c := range s.GetCampaigns() {
		out[c.GetId()] = c
	}
	return out
}

func TestSnapshotContent(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser()
	// Business time: 2031-03-01, one ordinary second is a business hour.
	epoch := time.Date(2031, 3, 1, 0, 0, 0, 0, time.UTC)
	settings := bizclock.Settings{EpochMS: epoch.UnixMilli(), StartedMS: time.Now().UnixMilli(), TimeScale: 1}
	start := func(d time.Duration) time.Time { return epoch.Add(d) }

	running := s.live(s.campaignAt(adv, start(-time.Hour), time.Time{}))
	soon := s.live(s.campaignAt(adv, start(23*time.Hour), time.Time{}))
	s.live(s.campaignAt(adv, start(25*time.Hour), time.Time{}))
	s.live(s.campaignAt(adv, start(-48*time.Hour), start(-time.Hour))) // over
	endsLater := s.live(s.campaignAt(adv, start(-48*time.Hour), start(time.Hour)))
	s.post(s.live(s.campaignAt(adv, start(-time.Hour), time.Time{})), "pause")
	s.post(s.campaignAt(adv, start(-time.Hour), time.Time{}), "resume") // no creative
	other := s.advertiser()
	s.live(s.campaignAt(other, start(-time.Hour), time.Time{}))
	s.exec("UPDATE advertiser SET status = 'paused' WHERE id = $1", other)

	s.published()
	f := newFiles(t)
	w, metrics := s.writer(f, settings)
	before := time.Now()
	write(t, w)
	got := load(t, f.dir)
	want := []uint32{uint32(running.ID), uint32(soon.ID), uint32(endsLater.ID)}
	if ids := slices.Sorted(maps.Keys(byID(got))); !slices.Equal(ids, want) {
		t.Fatalf("campaigns %v, want %v", ids, want)
	}
	for _, c := range got.Campaigns {
		rec, err := catalog.Get(t.Context(), s.pool, int32(c.Id))
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(c, rec.Proto()) || !c.Active {
			t.Errorf("campaign %d: %v", c.Id, c)
		}
	}
	if got.KillSwitch != nil {
		t.Errorf("a kill switch that was never touched: %v", got.KillSwitch)
	}
	now := ends(t)
	if len(got.Offsets) != partitions {
		t.Fatalf("offsets %v", got.Offsets)
	}
	for i, o := range got.Offsets {
		if o.Partition != int32(i) || o.NextOffset != now[o.Partition] {
			t.Errorf("offset %v, the end is %d", o, now[o.Partition])
		}
	}
	if got.CreatedMs < before.UnixMilli() || got.Version < uint64(got.CreatedMs) {
		t.Errorf("created %d, version %d", got.CreatedMs, got.Version)
	}
	for name, value := range map[string]float64{
		"control_snapshot_campaigns": 3, "control_snapshot_version": float64(got.Version),
	} {
		if g := metric(t, metrics, name).GetGauge().GetValue(); g != value {
			t.Errorf("%s = %v", name, g)
		}
	}

	s.request("POST", "/v1/system/kill-switch", "", `{"on":true}`, 200, nil)
	s.published()
	write(t, w)
	next := load(t, f.dir)
	if !next.KillSwitch.GetOn() || next.KillSwitch.GetVersion() != 1 || next.Version <= got.Version {
		t.Errorf("kill switch %v, version %d after %d", next.KillSwitch, next.Version, got.Version)
	}
}

func list(t *testing.T, dir string) (out []string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "snapshots"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func put(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, "snapshots", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotFiles(t *testing.T) {
	s := newStand(t)
	f := newFiles(t)
	w, _ := s.writer(f, bizclock.Settings{})
	for range 12 {
		write(t, w)
	}
	if got := list(t, f.dir); len(got) != 11 { // ten and the pointer
		t.Fatalf("files %v", got)
	}

	// What a killed writer left goes; a file of another kind stays.
	put(t, f.dir, ".tmp-abandoned", "half")
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(filepath.Join(f.dir, "snapshots/.tmp-abandoned"), past, past); err != nil {
		t.Fatal(err)
	}
	put(t, f.dir, "notes.txt", "x")
	// A pointer from the future, say of a machine with another clock: the next
	// version is above it.
	future := uint64(time.Now().Add(1000 * time.Hour).UnixMilli())
	put(t, f.dir, "current.json", fmt.Sprintf(`{"version":%d}`, future))
	write(t, w)
	if got := load(t, f.dir).Version; got != future+1 {
		t.Errorf("version %d after %d", got, future)
	}
	if slices.Contains(list(t, f.dir), ".tmp-abandoned") || !slices.Contains(list(t, f.dir), "notes.txt") {
		t.Errorf("files %v", list(t, f.dir))
	}
	// Above a file that never got a pointer too.
	put(t, f.dir, fmt.Sprintf("%d.pb.zst", future+100), "orphan")
	write(t, w)
	if got := load(t, f.dir).Version; got != future+101 {
		t.Errorf("version %d", got)
	}
	// A broken pointer is replaced.
	put(t, f.dir, "current.json", "{")
	write(t, w)
	if got := load(t, f.dir).Version; got != future+102 {
		t.Errorf("version %d", got)
	}
}

func TestSnapshotOfAStandbyIsNotWritten(t *testing.T) {
	s := newStand(t)
	f := newFiles(t)
	w, _ := s.writer(f, bizclock.Settings{})
	lost := errors.New("lost")
	if err := w.Write(t.Context(), func(context.Context) error { return lost }); !errors.Is(err, lost) {
		t.Errorf("%v", err)
	}
	if got := list(t, f.dir); len(got) != 0 {
		t.Errorf("files %v", got)
	}
	write(t, w)
	before := load(t, f.dir).Version
	// Lost after the file, before the pointer.
	calls := 0
	err := w.Write(t.Context(), func(context.Context) error {
		if calls++; calls > 1 {
			return lost
		}
		return nil
	})
	if !errors.Is(err, lost) || load(t, f.dir).Version != before {
		t.Errorf("%v, the pointer moved", err)
	}
}

// The leader writes at once; the instance that does not lead writes nothing; a
// leader that lost the lock while it was building writes nothing either.
func TestOnlyTheLeaderWritesSnapshots(t *testing.T) {
	s := newStand(t)
	f := newFiles(t)
	read, release := make(chan struct{}), make(chan struct{})
	first, _ := s.writer(f, bizclock.Settings{}, func(o *snapshot.Options) {
		o.AfterRead = func() { close(read); <-release }
	})
	refused := make(chan error, 1)
	a := s.publisher(func(o *publish.Options) {
		o.Lead = func(ctx context.Context, held publish.Held) {
			// Not ctx: an instance that slept does not know yet.
			refused <- first.Write(context.WithoutCancel(ctx), held)
		}
	})
	<-read
	if got := list(t, f.dir); len(got) != 0 {
		t.Fatalf("files %v", got)
	}
	s.killLock()
	g := newFiles(t)
	second, _ := s.writer(g, bizclock.Settings{})
	b := s.publisher(func(o *publish.Options) {
		o.Lead = func(ctx context.Context, held publish.Held) { second.Run(ctx, held) }
	})
	wait(t, "the snapshot of the new leader", func() bool { return len(list(t, g.dir)) == 2 })
	close(release)
	if err := <-refused; err == nil || !strings.Contains(err.Error(), "lock is lost") {
		t.Errorf("%v", err)
	}
	if got := list(t, f.dir); len(got) != 0 {
		t.Errorf("files of the old leader %v", got)
	}
	a.stop()
	b.stop()
}

// state is what a reader of the topic ends up with.
func apply(state map[uint32]*dspv1.Campaign, u *dspv1.CampaignUpdate) {
	if c := u.GetUpsert(); c != nil && c.Version > state[c.Id].GetVersion() {
		state[c.Id] = c
	}
}

// A change made while the snapshot is built, after the database was read: the
// snapshot and the messages from its offsets on give the state of the database.
func TestChangeWhileTheSnapshotIsBuilt(t *testing.T) {
	s := newStand(t)
	p := s.publisher()
	adv := s.advertiser()
	paused := s.live(s.campaign(adv))
	changed := s.live(s.campaign(adv))
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })

	f := newFiles(t)
	var added catalog.Campaign
	w, _ := s.writer(f, bizclock.Settings{}, func(o *snapshot.Options) {
		o.AfterRead = func() {
			paused = s.post(paused, "pause")
			added = s.live(s.campaign(adv))
			// Published before the pointer: offsets taken now would miss it.
			wait(t, "publication", func() bool { return p.watermark() == s.lastID() })
		}
	})
	write(t, w)
	snap := load(t, f.dir)
	state := byID(snap)
	if !state[uint32(paused.ID)].GetActive() || state[uint32(added.ID)] != nil {
		t.Fatal("the change is in the snapshot: the test does not test")
	}
	from := map[int32]int64{}
	for _, o := range snap.Offsets {
		from[o.Partition] = o.NextOffset
	}
	log := follow(t, from)
	wait(t, "messages", func() bool {
		return log.has(paused.ID, uint64(paused.Version)) && log.has(added.ID, uint64(added.Version))
	})
	for _, m := range log.all() {
		apply(state, m.update)
	}
	for _, id := range []int32{paused.ID, changed.ID, added.ID} {
		rec, err := catalog.Get(t.Context(), s.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(state[uint32(id)], rec.Proto()) {
			t.Errorf("campaign %d: %v, the database has %v", id, state[uint32(id)], rec.Proto())
		}
	}
}

// The sample that control writes and bidder reads, without either importing the
// other. "go test -run TestSample -update" rewrites it.
const sampleDir = "../../../../testdata/contracts/snapshot"

func sample() []*dspv1.Campaign {
	return []*dspv1.Campaign{{
		Id: 1, AdvertiserId: 7, Active: true, Goal: dspv1.Goal_GOAL_CPC, GoalPriceMicros: 5_000_000,
		MaxBidMicros: 100_000, DailyBudgetMicros: 1_000_000_000, TotalBudgetMicros: 9_000_000_000,
		StartsMs: 1_767_225_600_000, EndsMs: 1_798_761_600_000, FreqCount: 3, FreqHours: 24,
		Timezone: "Europe/Moscow", PacingAsap: true, Version: 4,
		Targeting: &dspv1.Targeting{
			Regions: []string{"RU-MOW"}, DeviceTypes: []uint32{4}, Os: []string{"Android"}, Languages: []string{"ru"},
			IabCategories: []string{"IAB1"}, ExchangeIds: []uint32{1}, Hours: []uint32{0, 167},
			DomainsAllow: []string{"a.example"}, DomainsDeny: []string{"b.example"},
			SegmentsAny: []uint32{11}, SegmentsNone: []uint32{12},
		},
		Creatives: []*dspv1.Creative{{
			Id: 2, Width: 300, Height: 250, ImageUrl: "https://cdn.example/a.jpg",
			LandingUrl: "https://adv.example/", Adomain: "adv.example", IabCategories: []string{"IAB1-1"}, Erid: "e1",
		}},
	}}
}

func TestSample(t *testing.T) {
	if *update {
		s := newStand(t)
		if err := os.RemoveAll(sampleDir); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(sampleDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeSample(t, s, sampleDir)
		return
	}
	got := load(t, sampleDir)
	if len(got.Campaigns) != len(sample()) || !proto.Equal(got.Campaigns[0], sample()[0]) ||
		!got.KillSwitch.GetOn() || got.KillSwitch.GetVersion() != 2 || len(got.Offsets) != partitions {
		t.Errorf("the sample holds %v", got)
	}
	// What control writes today from the same database is the sample.
	s := newStand(t)
	f := newFiles(t)
	writeSample(t, s, f.dir)
	fresh := load(t, f.dir)
	fresh.Version, fresh.CreatedMs, fresh.Offsets = got.Version, got.CreatedMs, got.Offsets
	if !proto.Equal(fresh, got) {
		t.Errorf("control writes %v\nthe sample is %v", fresh, got)
	}
}

// writeSample puts the campaign of the sample into the database and writes its
// snapshot with the writer of the program.
func writeSample(t *testing.T, s *stand, dir string) {
	t.Helper()
	store, err := blob.NewDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	insert, err := os.ReadFile("testdata/sample.sql")
	if err != nil {
		t.Fatal(err)
	}
	s.exec(string(insert))
	w, _ := s.writer(files{dir, store}, bizclock.Settings{
		EpochMS: 1_767_300_000_000, StartedMS: time.Now().UnixMilli(), TimeScale: 1,
	})
	write(t, w)
}

// The case of the audit of task 204. A version that was active is in Kafka but
// not marked, the campaign is paused, and a new leader writes a snapshot that
// leaves it out. The repeat of the old version comes after the offsets of that
// snapshot: the pointer may appear only once the pause is in Kafka too, or a
// bidder that starts from the snapshot bids for a paused campaign.
func TestNoPointerBeforeTheSeenChangesArePublished(t *testing.T) {
	s := newStand(t)
	var arm atomic.Bool
	sent, dead := make(chan struct{}), make(chan struct{})
	first := s.publisher(func(o *publish.Options) {
		o.AfterSend = func() {
			if arm.CompareAndSwap(true, false) {
				close(sent)
				<-dead // it never marks
			}
		}
	})
	var died sync.Once
	die := func() { died.Do(func() { close(dead) }) }
	t.Cleanup(die) // before the stop of the publisher
	c := s.post(s.live(s.campaign(s.advertiser())), "pause")
	wait(t, "watermark", func() bool { return first.watermark() == s.lastID() })
	arm.Store(true)
	active := s.post(c, "resume")
	<-sent
	s.killLock()
	paused := s.post(active, "pause")

	f := newFiles(t)
	read := make(chan struct{})
	w, _ := s.writer(f, bizclock.Settings{}, func(o *snapshot.Options) {
		o.AfterRead = func() { close(read) }
	})
	send := make(chan struct{})
	var once, sending sync.Once
	let := func() { sending.Do(func() { close(send) }) }
	s.publisher(func(o *publish.Options) {
		o.BeforeSend = func() { once.Do(func() { <-send }) }
		o.Lead = func(ctx context.Context, held publish.Held) { w.Run(ctx, held) }
	})
	t.Cleanup(let)
	<-read
	sleep(time.Second)
	if got := list(t, f.dir); len(got) != 0 {
		t.Errorf("a snapshot is current before the pause is published: %v", got)
	}
	let()
	die()
	wait(t, "snapshot", func() bool { return len(list(t, f.dir)) == 2 })

	snap := load(t, f.dir)
	if byID(snap)[uint32(c.ID)] != nil {
		t.Fatal("the paused campaign is in the snapshot: the test does not test")
	}
	// What a bidder reads before its first bid: from the offsets of the snapshot
	// to the ends the topic has now.
	from := map[int32]int64{}
	for _, o := range snap.Offsets {
		from[o.Partition] = o.NextOffset
	}
	after := follow(t, from)
	wait(t, "the pause", func() bool { return after.has(c.ID, uint64(paused.Version)) })
	if got := after.versions(c.ID); got[0] != uint64(active.Version) {
		t.Fatalf("no repeat of the old version after the offsets: the test does not test: %v", got)
	}
	state := byID(snap)
	for _, m := range after.all() {
		apply(state, m.update)
	}
	if got := state[uint32(c.ID)]; got.GetActive() || got.GetVersion() != uint64(paused.Version) {
		t.Errorf("the campaign ends as %v", got)
	}
}

// The wait for the publication covers what the reading saw, not what comes
// after it, and ends with the lock and with the time of the caller.
func TestSnapshotWaitsForWhatItHasSeenOnly(t *testing.T) {
	s := newStand(t)
	s.campaign(s.advertiser())
	s.live(s.campaign(s.advertiser()))
	f := newFiles(t)

	w, _ := s.writer(f, bizclock.Settings{})
	lost := errors.New("lost")
	var calls atomic.Int32
	err := w.Write(t.Context(), func(context.Context) error {
		if calls.Add(1) > 3 {
			return lost
		}
		return nil
	})
	if !errors.Is(err, lost) || len(list(t, f.dir)) != 0 {
		t.Errorf("lost while waiting: %v, files %v", err, list(t, f.dir))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if err := w.Write(ctx, leading); !errors.Is(err, context.DeadlineExceeded) || len(list(t, f.dir)) != 0 {
		t.Errorf("nothing publishes: %v, files %v", err, list(t, f.dir))
	}

	// A change made after the reading is never published here.
	seen := s.lastID()
	w, _ = s.writer(f, bizclock.Settings{}, func(o *snapshot.Options) {
		o.AfterRead = func() {
			s.live(s.campaign(s.advertiser()))
			s.exec("UPDATE outbox SET published_at = now() WHERE id <= $1", seen)
		}
	})
	write(t, w)
	if n := s.count("SELECT count(*) FROM outbox WHERE published_at IS NULL"); n == 0 {
		t.Error("the later change is published: the test does not test")
	}
}

// published marks every record as published, as the publisher does, for the
// tests of the writer alone.
func (s *stand) published() {
	s.t.Helper()
	s.exec("UPDATE outbox SET published_at = now() WHERE published_at IS NULL")
}

// The offsets are taken before the database is read: a change made between the
// two is in the snapshot, or behind its offsets.
func TestChangeBetweenTheOffsetsAndTheReading(t *testing.T) {
	s := newStand(t)
	p := s.publisher()
	c := s.live(s.campaign(s.advertiser()))
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })
	f := newFiles(t)
	w, _ := s.writer(f, bizclock.Settings{}, func(o *snapshot.Options) {
		o.BetweenOffsetsAndRead = func() {
			c = s.post(c, "pause")
			wait(t, "publication", func() bool { return p.watermark() == s.lastID() })
		}
	})
	write(t, w)
	snap := load(t, f.dir)
	state := byID(snap)
	// The pause is read from the database, or it is behind the offsets.
	if state[uint32(c.ID)] == nil {
		return
	}
	from := map[int32]int64{}
	for _, o := range snap.Offsets {
		from[o.Partition] = o.NextOffset
	}
	log := follow(t, from)
	wait(t, "the pause behind the offsets", func() bool { return log.has(c.ID, uint64(c.Version)) })
}

// A snapshot of more campaigns than are read at once shows one moment of the
// database. Neighbours in two parts of the reading are changed in pairs, in one
// transaction, while the writer is between the parts: the snapshot has every
// pair as it was before, or the parts were read at different moments.
func TestSnapshotOfManyCampaignsIsOfOneMoment(t *testing.T) {
	// More than two parts of 500 (decision 019, 19): the neighbours 500 and
	// 501, 1000 and 1001 fall into different ones.
	const campaigns, old, changed = 1100, 1_000_000, 2_000_000
	pairs := []uint32{500, 501, 1000, 1001}
	s := newStand(t)
	adv := s.advertiser()
	s.exec(`INSERT INTO campaign (advertiser_id, name, status, goal, goal_price_micros, max_bid_micros,
    daily_budget_micros, starts_at)
SELECT $1, 'c', 'active', 'cpm', 100000000, $2, 5000000, '2020-01-01' FROM generate_series(1, $3)`,
		adv, old, campaigns)
	s.exec(`INSERT INTO creative (campaign_id, width, height, image_url, landing_url, adomain, moderation)
SELECT id, 300, 250, 'https://cdn.example/a.jpg', 'https://adv.example/', 'adv.example', 'approved' FROM campaign`)

	// The writer reaches the database by a way that stops at the first reading
	// of creatives: the first part of the campaigns is read by then.
	way := newProxy(t)
	cfg := s.cfg
	cfg.Addr = way.listener.Addr().String()
	pool, err := db.Open(t.Context(), cfg, dbPassword)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	var done atomic.Bool
	way.trap.Store(&trap{text: []byte("FROM creative WHERE campaign_id = ANY"), do: func() {
		tag, err := s.pool.Exec(context.Background(),
			"UPDATE campaign SET max_bid_micros = $1, version = version + 1 WHERE id = ANY($2)",
			changed, []int32{500, 501, 1000, 1001})
		if err != nil || tag.RowsAffected() != int64(len(pairs)) {
			t.Errorf("the change: %v, %v", tag, err)
		}
		done.Store(true)
	}})
	f := newFiles(t)
	w, _ := s.writer(f, bizclock.Settings{}, func(o *snapshot.Options) { o.Pool = pool })

	check := func(want int64, version uint64) {
		t.Helper()
		write(t, w)
		got := byID(load(t, f.dir))
		if len(got) != campaigns {
			t.Fatalf("%d campaigns in the snapshot, want %d", len(got), campaigns)
		}
		for _, id := range pairs {
			if c := got[id]; c.GetMaxBidMicros() != want || c.GetVersion() != version {
				t.Errorf("campaign %d: bid %d of version %d, want %d of %d", id, c.GetMaxBidMicros(), c.GetVersion(),
					want, version)
			}
		}
	}
	check(old, 1)
	if !done.Load() {
		t.Fatal("nothing was changed during the reading: the test does not test")
	}
	// The change is there for the next one.
	check(changed, 2)
}
