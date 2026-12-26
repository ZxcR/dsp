package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// campaign is taken by a request of the region "T<id>".
func campaign(id uint32, version uint64, price int64) *dspv1.Campaign {
	return &dspv1.Campaign{
		Id: id, AdvertiserId: 7, Active: true, Timezone: "UTC", PacingAsap: true, Version: version,
		Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: price * 1_000_000, MaxBidMicros: 500_000,
		Targeting: &dspv1.Targeting{Regions: []string{"T" + strconv.Itoa(int(id))}},
		Creatives: []*dspv1.Creative{{Id: id*10 + 1, Width: 300, Height: 250, Adomain: "shop.example", ImageUrl: "http://c/1.png"}},
	}
}

func paused(id uint32, version uint64) *dspv1.CampaignUpdate {
	return upsert(&dspv1.Campaign{Id: id, Version: version})
}

func killSwitch(on bool, version uint64) *dspv1.CampaignUpdate {
	return &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_KillSwitch{
		KillSwitch: &dspv1.KillSwitch{On: on, Version: version},
	}}
}

// running is a bidder on a topic and a folder of its own.
type running struct {
	*program
	t          *testing.T
	log        *tail
	bid, admin string
	http       *http.Client
}

// launch starts the program and does not wait for it to be ready.
func launch(t *testing.T, top *topic, dir string, env ...string) *running {
	t.Helper()
	p := start(t, append([]string{
		"DSP_FILES_DIR=" + dir, "DSP_KAFKA_BROKERS=" + top.broker,
		"DSP_SNAPSHOT_REBUILD_INTERVAL_S=1", "DSP_BIDDER_EXPLORE_SHARE=0",
		"DSP_BIDDER_TMAX_DEFAULT_MS=3000000",
	}, env...)...)
	admin, _ := p.until("started")["admin_addr"].(string)
	bid, _ := p.until("listening")["http_addr"].(string)
	r := &running{
		program: p, t: t, log: p.follow(), bid: bid, admin: admin,
		http: &http.Client{Timeout: 30 * time.Second},
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("the end of the log:\n" + r.log.String())
		}
	})
	return r
}

func (r *running) isReady() bool {
	status, _ := get(r.t, r.admin, "/readyz")
	return status == http.StatusOK
}

func (r *running) ready(limit time.Duration) time.Duration {
	r.t.Helper()
	return until(r.t, limit, "readiness", r.isReady)
}

// ask returns the answer to a request that only this campaign takes, empty
// without a bid.
func (r *running) ask(id uint32) string {
	r.t.Helper()
	body := fmt.Sprintf(`{"id":"r","at":2,"tmax":3000000,"imp":[{"id":"1","banner":{"w":300,"h":250}}],`+
		`"device":{"geo":{"region":"T%d"}}}`, id)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://"+r.bid+"/openrtb/lab-main", strings.NewReader(body))
	if err != nil {
		r.t.Fatal(err)
	}
	res, err := r.http.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		r.t.Fatal(err)
	}
	return string(out)
}

func (r *running) bids(id uint32) bool { return r.ask(id) != "" }

// wait waits until the campaign bids, or does not.
func (r *running) wait(limit time.Duration, id uint32, bids bool) time.Duration {
	r.t.Helper()
	return until(r.t, limit, fmt.Sprintf("campaign %d bidding=%t", id, bids),
		func() bool { return r.bids(id) == bids })
}

// metric is the value of a series of /metrics.
func (r *running) metric(series string) float64 {
	r.t.Helper()
	_, body := get(r.t, r.admin, "/metrics")
	for line := range strings.Lines(body) {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), series+" "); ok {
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				r.t.Fatal(err)
			}
			return v
		}
	}
	r.t.Fatal("no series " + series)
	return 0
}

func nobid(reason string) string {
	return `bidder_nobid_total{exchange="lab-main",reason="` + reason + `"}`
}

// stop sends SIGTERM and takes the exit code, which must come within drain_s.
func (r *running) stop() {
	r.t.Helper()
	at := time.Now()
	r.signal()
	select {
	case <-r.log.ended:
	case <-time.After(20 * time.Second):
		r.t.Fatal("still running; log:\n" + r.log.String())
	}
	_ = r.cmd.Wait()
	if code := r.cmd.ProcessState.ExitCode(); code != 0 {
		r.t.Error("exit code", code, r.log.String())
	}
	if took := time.Since(at); took > 13*time.Second { // DSP_BIDDER_DRAIN_S of the tests
		r.t.Error("stopped after", took)
	}
}

func snapshotOf(top *topic, version uint64, campaigns ...*dspv1.Campaign) *dspv1.Snapshot {
	return &dspv1.Snapshot{Version: version, Campaigns: campaigns, Offsets: top.offsets()}
}

// The whole way over Kafka: the start on a snapshot with what was written after
// it, then changes while running.
func TestKafkaUpdates(t *testing.T) {
	top := newTopic(t, 1)
	top.send(0, upsert(campaign(9, 1, 100))) // before the snapshot: not read
	dir := t.TempDir()
	writeSnapshot(t, dir, snapshotOf(top, 1, campaign(1, 1, 100), campaign(2, 1, 100)))
	// Written after the snapshot and before the start.
	top.send(0, paused(2, 2), upsert(campaign(3, 1, 100)))
	stopControl := top.control(nil)

	r := launch(t, top, dir)
	r.ready(30 * time.Second)
	if !r.bids(1) || r.bids(2) || !r.bids(3) || r.bids(9) {
		t.Fatal("after the start", r.bids(1), r.bids(2), r.bids(3), r.bids(9))
	}

	top.send(0, paused(1, 2))
	r.wait(10*time.Second, 1, false)
	top.send(0, upsert(campaign(1, 3, 100)))
	r.wait(10*time.Second, 1, true)
	top.send(0, upsert(campaign(4, 1, 100)))
	r.wait(10*time.Second, 4, true)
	top.send(0, upsert(campaign(4, 2, 150)))
	until(t, 10*time.Second, "the new price", func() bool { return strings.Contains(r.ask(4), `"price":150,`) })

	// An old version and a repeat bring nothing back.
	top.send(0, paused(3, 5))
	r.wait(10*time.Second, 3, false)
	top.send(0, upsert(campaign(3, 1, 100)), upsert(campaign(3, 5, 100)), upsert(campaign(5, 1, 100)))
	r.wait(10*time.Second, 5, true) // the index has been built since
	if r.bids(3) {
		t.Fatal("an old message revived a paused campaign")
	}

	// A new snapshot while running: 6 has come into its window, 5 is archived.
	writeSnapshot(t, dir, snapshotOf(top, 2, campaign(1, 3, 100), campaign(4, 2, 150), campaign(6, 1, 100)))
	r.wait(10*time.Second, 6, true)
	r.wait(10*time.Second, 5, false)
	if !r.bids(1) || r.bids(3) || r.metric("bidder_snapshot_version") != 2 {
		t.Fatal("after the new snapshot")
	}

	// The kill switch of the stream.
	top.send(0, killSwitch(true, 1))
	r.wait(10*time.Second, 1, false)
	if r.metric(nobid("kill_switch")) == 0 || r.metric("bidder_kill_switch") != 1 {
		t.Fatal("kill switch metrics")
	}
	top.send(0, killSwitch(false, 2))
	r.wait(10*time.Second, 1, true)
	// 2, 3 and 5 are not in the new snapshot: 1, 4 and 6 are left.
	if r.metric("bidder_campaigns") != 3 || r.metric("bidder_campaigns_stopped") != 0 ||
		r.metric("bidder_snapshot_age_seconds") > 30 {
		t.Fatal("metrics")
	}
	stopControl()
	r.stop() // while the topic is read
}

// control is stopped at the start: ready, and no bids until its heartbeats. One
// partition of three that lags stops the bids too.
func TestKafkaHeartbeats(t *testing.T) {
	top := newTopic(t, 3)
	for p := range int32(3) {
		top.heartbeat(p, time.Hour) // of a control that stopped long ago
	}
	dir := t.TempDir()
	writeSnapshot(t, dir, snapshotOf(top, 1, campaign(1, 1, 100)))
	r := launch(t, top, dir, "DSP_SNAPSHOT_MAX_AGE_S=3")
	r.ready(30 * time.Second)
	if r.bids(1) || r.metric(nobid("stale_snapshot")) == 0 {
		t.Fatal("a bid on old heartbeats")
	}
	var lagging atomic.Int32
	lagging.Store(-1)
	stopControl := top.control(func(p int32) bool { return p != lagging.Load() })
	r.wait(10*time.Second, 1, true)
	lagging.Store(1)
	r.wait(10*time.Second, 1, false)
	lagging.Store(-1)
	r.wait(10*time.Second, 1, true)
	stopControl()
	took := r.wait(10*time.Second, 1, false)
	if took < time.Second {
		t.Error("stale at once", took)
	}
	r.stop()
}

func TestKafkaKillSwitchAtStart(t *testing.T) {
	top := newTopic(t, 1)
	dir := t.TempDir()
	s := snapshotOf(top, 1, campaign(1, 1, 100))
	s.KillSwitch = &dspv1.KillSwitch{On: true, Version: 1}
	writeSnapshot(t, dir, s)
	top.control(nil)
	r := launch(t, top, dir)
	r.ready(30 * time.Second)
	for range 20 {
		if r.bids(1) {
			t.Fatal("a bid with the kill switch on")
		}
	}
	if r.metric(nobid("kill_switch")) != 20 {
		t.Fatal(r.metric(nobid("kill_switch")))
	}
	r.stop()
}

func TestKafkaUnavailable(t *testing.T) {
	top := newTopic(t, 1)
	dir := t.TempDir()
	writeSnapshot(t, dir, snapshotOf(top, 1, campaign(1, 1, 100)))
	unpause := pauseBroker(t)
	r := launch(t, top, dir, "DSP_SNAPSHOT_MAX_AGE_S=5")
	<-time.After(3 * time.Second)
	if status, _ := get(t, r.admin, "/healthz"); status != http.StatusOK || r.isReady() || r.bids(1) {
		t.Fatal("without Kafka", status, r.isReady())
	}
	unpause()
	top.control(nil)
	r.ready(30 * time.Second)
	r.wait(10*time.Second, 1, true)

	unpause = pauseBroker(t)
	took := r.wait(15*time.Second, 1, false)
	if took < 3*time.Second || !r.isReady() {
		t.Error("stale after", took, "ready", r.isReady())
	}
	unpause()
	r.wait(30*time.Second, 1, true)
	r.stop()
}

// SIGTERM while the program waits for Kafka at its start.
func TestKafkaStopAtStart(t *testing.T) {
	top := newTopic(t, 1)
	dir := t.TempDir()
	writeSnapshot(t, dir, snapshotOf(top, 1, campaign(1, 1, 100)))
	pauseBroker(t)
	r := launch(t, top, dir)
	until(t, 10*time.Second, "the snapshot", func() bool { return r.log.has("snapshot loaded") })
	r.stop()
}

func TestKafkaTopicReset(t *testing.T) {
	top := newTopic(t, 1)
	dir := t.TempDir()
	// Offsets far from the start, so that the new topic cannot hold them.
	for range 20 {
		top.heartbeat(0, 0)
	}
	writeSnapshot(t, dir, snapshotOf(top, 1, campaign(1, 5, 100)))
	stopControl := top.control(nil)
	r := launch(t, top, dir, "DSP_SNAPSHOT_MAX_AGE_S=4")
	r.ready(30 * time.Second)
	r.wait(10*time.Second, 1, true)

	stopControl()
	top.create()
	until(t, 30*time.Second, "the reset to be noticed", func() bool { return r.log.has("waiting for a new snapshot") })
	// The old snapshot stays useless, the program goes on.
	top.control(nil)
	r.wait(20*time.Second, 1, false)
	if !r.isReady() {
		t.Fatal("not ready")
	}
	// Versions start over.
	writeSnapshot(t, dir, snapshotOf(top, 2, campaign(1, 1, 100), campaign(2, 1, 100)))
	r.wait(20*time.Second, 2, true)
	top.send(0, paused(1, 2))
	r.wait(10*time.Second, 1, false)
	r.stop()
}

// crowd makes campaigns as of TZ 6.1 that no request of the tests matches, but
// which the index must hold.
func crowd(from uint32, n int) []*dspv1.Campaign {
	r := rand.New(rand.NewPCG(1, 2))
	out := make([]*dspv1.Campaign, n)
	for i := range out {
		c := campaign(from+uint32(i), 1, 50)
		c.Targeting.Regions = nil
		for range 5 {
			c.Targeting.Regions = append(c.Targeting.Regions, "R"+strconv.Itoa(r.IntN(80)))
		}
		for range 20 {
			c.Targeting.IabCategories = append(c.Targeting.IabCategories, "IAB"+strconv.Itoa(r.IntN(300)))
		}
		c.Timezone = []string{"Europe/Moscow", "Asia/Kolkata", "Asia/Vladivostok"}[r.IntN(3)]
		out[i] = c
	}
	return out
}

// memory is a field of /proc/<pid>/status in MiB.
func memory(pid int, field string) int {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		return 0
	}
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, field+":"); ok {
			kb, _ := strconv.Atoi(strings.Fields(rest)[0])
			return kb >> 10
		}
	}
	return 0
}

// Many campaigns and 200 edits a second: ready within 30 s, a pause acts within
// 1 s, other edits within two intervals of the builds (TZ 6.2, I6). The measure
// of the task is at 50 000 campaigns, without -race: DSP_BIDDER_SCALE=1. A run
// of every day takes a tenth of them, for the memory of a shared machine.
func TestKafkaScale(t *testing.T) {
	crowded := 5_000
	if os.Getenv("DSP_BIDDER_SCALE") != "" {
		crowded = 50_000
	}
	const (
		targets  = 12
		interval = 5 * time.Second
	)
	top := newTopic(t, 1)
	dir := t.TempDir()
	campaigns := crowd(1000, crowded)
	for id := uint32(1); id <= targets; id++ {
		campaigns = append(campaigns, campaign(id, 1, 100))
	}
	writeSnapshot(t, dir, snapshotOf(top, 1, campaigns...))
	top.control(nil)

	started := time.Now()
	r := launch(t, top, dir, "DSP_SNAPSHOT_REBUILD_INTERVAL_S=5", "GOMAXPROCS=2")
	r.ready(30 * time.Second)
	r.wait(10*time.Second, 1, true)
	readyIn := time.Since(started)
	pid := r.cmd.Process.Pid
	atStart, peakAtStart := memory(pid, "VmRSS"), memory(pid, "VmHWM")

	// 200 edits a second to campaigns of the crowd, in batches of 20.
	var edits atomic.Uint64
	editing := every(t, 100*time.Millisecond, func() {
		batch := make([]*dspv1.CampaignUpdate, 20)
		for i := range batch {
			n := edits.Add(1)
			c := campaigns[n%uint64(crowded)]
			batch[i] = upsert(&dspv1.Campaign{
				Id: c.Id, AdvertiserId: c.AdvertiserId, Active: true, Timezone: c.Timezone, PacingAsap: true,
				Version: 2 + n/uint64(crowded), Goal: c.Goal, GoalPriceMicros: c.GoalPriceMicros + 1,
				MaxBidMicros: c.MaxBidMicros, Targeting: c.Targeting, Creatives: c.Creatives,
			})
		}
		if err := top.produce(0, batch...); err != nil {
			t.Error(err)
		}
	})
	editedFrom := time.Now()

	var worstPause, worstEdit time.Duration
	for id := uint32(1); id <= targets/2; id++ {
		// At different places of the cycle of the builds.
		<-time.After(time.Duration(id) * 700 * time.Millisecond)
		// Written beside the requests: the time counts from before the write
		// to the last answer with a bid, more than from the receipt.
		written := make(chan struct{})
		sent := time.Now()
		go func() {
			defer close(written)
			top.send(0, paused(id, 2))
		}()
		lastBid := sent
		for quiet := 0; quiet < 50; {
			if r.bids(id) {
				lastBid, quiet = time.Now(), 0
			} else {
				quiet++
			}
			if time.Since(sent) > 10*time.Second {
				t.Fatal("still bidding 10 s after the pause")
			}
		}
		<-written
		worstPause = max(worstPause, lastBid.Sub(sent))

		other := id + targets/2
		sent = time.Now()
		top.send(0, upsert(campaign(other, 2, 150)))
		until(t, 30*time.Second, "the new price", func() bool { return strings.Contains(r.ask(other), `"price":150,`) })
		worstEdit = max(worstEdit, time.Since(sent))
	}
	rate := float64(edits.Load()) / time.Since(editedFrom).Seconds()

	// A new snapshot beside the old one, under the edits.
	writeSnapshot(t, dir, snapshotOf(top, 2, append(crowd(1000, crowded), campaign(100, 1, 100))...))
	until(t, 30*time.Second, "the new snapshot", func() bool { return r.metric("bidder_snapshot_version") == 2 })
	peakAtSwap := memory(pid, "VmHWM")

	builds := r.metric("bidder_rebuild_seconds_count")
	t.Logf("%d campaigns, ready in %s; worst pause %s, worst edit %s, at %.0f edits/s", crowded, readyIn, worstPause, worstEdit, rate)
	t.Logf("builds %d, mean %.3f s", int(builds), r.metric("bidder_rebuild_seconds_sum")/builds)
	t.Logf("memory, MiB: at start %d (peak %d), peak with the new snapshot %d", atStart, peakAtStart, peakAtSwap)
	if worstPause > time.Second {
		t.Error("a pause took", worstPause)
	}
	if worstEdit > 2*interval {
		t.Error("an edit took", worstEdit)
	}
	if rate < 150 {
		t.Error("only", rate, "edits a second were written: the measurement says nothing")
	}

	// SIGTERM while edits come and the index is built again and again.
	r.stop()
	editing()
}
