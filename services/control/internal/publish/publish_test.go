package publish_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/journal"
	"dsp-lab/services/control/internal/publish"
)

func TestPublishesChanges(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher()
	c := s.live(s.campaign(s.advertiser()))
	c = s.post(c, "pause")
	s.request("POST", "/v1/system/kill-switch", "", `{"on":true}`, 200, nil)

	wait(t, "message of the pause", func() bool { return log.has(c.ID, uint64(c.Version)) })
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })
	log.ordered(c.ID, c.Version)
	var kill *dspv1.KillSwitch
	for _, m := range log.all() {
		if m.key == "ks" {
			kill = m.update.GetKillSwitch()
		}
	}
	if !kill.GetOn() || kill.GetVersion() != 1 {
		t.Errorf("kill switch %v", kill)
	}
	if n := s.count("SELECT count(*) FROM outbox WHERE published_at IS NULL"); n != 0 {
		t.Errorf("%d records not marked", n)
	}
	// A heartbeat in every partition, again and again.
	before := len(log.heartbeats())
	wait(t, "heartbeats", func() bool {
		count := map[int32]int{}
		for _, m := range log.heartbeats()[before:] {
			if age := time.Since(time.UnixMilli(m.update.GetHeartbeat().GetAtMs())); age > 10*time.Second || age < -time.Second {
				t.Fatalf("a heartbeat of the age %v", age)
			}
			count[m.partition]++
		}
		return len(count) == partitions && count[0] >= 2 && count[1] >= 2 && count[2] >= 2
	})
	h := metric(t, p.metrics, "control_outbox_publish_delay_seconds").GetHistogram()
	if h.GetSampleCount() != uint64(s.lastID()) {
		t.Errorf("%d delays of %d records", h.GetSampleCount(), s.lastID())
	}
	if age := p.gauge("control_outbox_oldest_unpublished_seconds"); age != 0 {
		t.Errorf("age %v with nothing waiting", age)
	}
}

// A transaction with a smaller number commits after one with a larger: nothing
// is lost and the watermark does not pass the smaller number before it is
// confirmed.
func TestSmallerNumberCommittedLater(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher()
	wait(t, "leader", p.leads)

	ctx := t.Context()
	first, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Rollback(context.Background()) }()
	// The first statement of the transaction: it has no number of its own yet.
	if err := journal.Campaign(ctx, first, &dspv1.Campaign{Id: 1001, Version: 1}); err != nil {
		t.Fatal(err)
	}
	second, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.Campaign(ctx, second, &dspv1.Campaign{Id: 1002, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := second.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	small := s.lastID() - 1
	wait(t, "the larger number", func() bool { return log.has(1002, 1) })
	beats := len(log.heartbeats())
	wait(t, "rounds after it", func() bool { return len(log.heartbeats()) >= beats+3*partitions })
	if w := p.watermark(); w >= small {
		t.Fatalf("watermark %d passed the uncommitted number %d", w, small)
	}
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the smaller number", func() bool { return log.has(1001, 1) })
	wait(t, "watermark", func() bool { return p.watermark() == small+1 })
}

// The watermark rests on it: a transaction has its own number before a record
// of outbox takes one, also when writing the record is its first statement. The
// added column is evaluated together with the default of "id".
func TestTransactionIsNumberedBeforeTheRecord(t *testing.T) {
	s := newStand(t)
	s.exec("ALTER TABLE outbox ADD numbered boolean")
	s.exec("ALTER TABLE outbox ALTER numbered SET DEFAULT pg_current_xact_id_if_assigned() IS NOT NULL")
	tx, err := s.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.Campaign(t.Context(), tx, &dspv1.Campaign{Id: 1}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s.count("SELECT count(*) FROM outbox WHERE numbered") != 1 {
		t.Error("the record took its number before the transaction had one")
	}
}

// A number lost to a rollback does not hold the watermark.
func TestWatermarkPassesRolledBackNumbers(t *testing.T) {
	s := newStand(t)
	p := s.publisher()
	tx, err := s.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.Campaign(t.Context(), tx, &dspv1.Campaign{Id: 1}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	wait(t, "watermark", func() bool { return p.watermark() == 1 })
}

// child publishes and is killed as kill -9 does once Kafka has confirmed, with
// nothing marked.
func child(settings string) {
	var cfg config.Postgres
	if err := json.Unmarshal([]byte(settings), &cfg); err != nil {
		panic(err)
	}
	brokers = os.Getenv(childEnv + "_BROKERS")
	pool, err := db.Open(context.Background(), cfg, dbPassword)
	if err != nil {
		panic(err)
	}
	o := options(nil, pool, prometheus.NewRegistry())
	o.AfterSend = func() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL); select {} }
	p, err := publish.New(o)
	if err != nil {
		panic(err)
	}
	p.Run(context.Background())
}

func TestKilledBetweenWriteAndMark(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	c := s.live(s.campaign(s.advertiser()))

	settings, err := json.Marshal(s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"="+string(settings), childEnv+"_BROKERS="+brokers)
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(err.Error(), "killed") {
		t.Fatalf("the child was not killed: %v %s", err, out)
	}
	wait(t, "the first write", func() bool { return log.has(c.ID, uint64(c.Version)) })
	sent := len(log.versions(c.ID))
	if n := s.count("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL"); n != 0 {
		t.Fatalf("%d records marked", n)
	}
	p := s.publisher()
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })
	wait(t, "the repeat", func() bool { return len(log.versions(c.ID)) == 2*sent })
	if got := log.versions(c.ID); fmt.Sprint(got[sent:]) != fmt.Sprint(got[:sent]) {
		t.Errorf("repeated %v", got)
	}
}

// One of two instances writes. It loses its database: the other goes on, and
// the versions of a campaign never go back.
func TestTwoInstances(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	way := newProxy(t)
	first := s.publisher(s.through(way))
	wait(t, "leader", first.leads)
	var mu sync.Mutex
	secondSends := 0
	second := s.publisher(func(o *publish.Options) {
		o.BeforeSend = func() { mu.Lock(); secondSends++; mu.Unlock() }
	})

	c := s.live(s.campaign(s.advertiser()))
	wait(t, "messages", func() bool { return log.has(c.ID, uint64(c.Version)) })
	beats := len(log.heartbeats())
	wait(t, "heartbeats", func() bool { return len(log.heartbeats()) > beats+6 })
	mu.Lock()
	if second.leads() || secondSends != 0 {
		t.Errorf("the second writes: leader %v, %d writes", second.leads(), secondSends)
	}
	mu.Unlock()

	way.cut()
	c = s.post(c, "pause")
	wait(t, "the second leads", second.leads)
	wait(t, "the first gives up", func() bool { return !first.leads() })
	wait(t, "the change", func() bool { return log.has(c.ID, uint64(c.Version)) })
	c = s.post(c, "resume")
	wait(t, "the next change", func() bool { return log.has(c.ID, uint64(c.Version)) })
	wait(t, "watermark", func() bool { return second.watermark() == s.lastID() })
	log.ordered(c.ID, c.Version)
}

// Without its database the only instance sends nothing, heartbeats included.
func TestNoHeartbeatsWithoutTheDatabase(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	way := newProxy(t)
	p := s.publisher(s.through(way))
	wait(t, "heartbeats", func() bool { return len(log.heartbeats()) > 0 })
	way.cut()
	wait(t, "loss", func() bool { return !p.leads() })
	sleep(500 * time.Millisecond) // for the reader
	before := len(log.heartbeats())
	sleep(2 * time.Second)
	if after := len(log.heartbeats()); after != before {
		t.Errorf("%d heartbeats without the database", after-before)
	}
}

// An instance that stands between the check of the lock and the write, loses the
// lock and wakes up after its successor has published, writes nothing.
func TestSleeperDoesNotWrite(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	c := s.campaign(s.advertiser())

	asleep, wake := make(chan struct{}), make(chan struct{})
	var once, woke sync.Once
	release := func() { woke.Do(func() { close(wake) }) }
	first := s.publisher(func(o *publish.Options) {
		o.BeforeSend = func() { once.Do(func() { close(asleep); <-wake }) }
	})
	t.Cleanup(release) // before the stop of the publisher
	<-asleep
	s.killLock()
	second := s.publisher()
	wait(t, "the second leads", second.leads)
	c = s.post(c, "pause")
	wait(t, "the new version", func() bool { return log.has(c.ID, uint64(c.Version)) })
	release()
	wait(t, "the first gives up", func() bool { return !first.leads() })
	sleep(time.Second)
	log.ordered(c.ID, c.Version)
	if got := log.versions(c.ID); len(got) != int(c.Version) {
		t.Errorf("versions %v", got)
	}
}

// The loss of the lock stops a write that is in work, long before its deadline.
func TestLostLockStopsAWriteInWork(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher(func(o *publish.Options) {
		o.Timing.Send, o.Timing.Fence = 10*time.Second, 11*time.Second
		o.Timing.Retry = time.Minute // it does not come back within the test
		o.Heartbeat = time.Hour      // one heartbeat: the write in work is the change
	})
	wait(t, "the heartbeat", func() bool { return len(log.heartbeats()) == partitions })
	resume := pauseKafka(t)
	c := s.campaign(s.advertiser())
	wait(t, "the write in work", func() bool { return p.gauge("control_outbox_oldest_unpublished_seconds") > 0.5 })
	start := time.Now()
	s.killLock()
	wait(t, "the end of the leadership", func() bool { return !p.leads() })
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("stopped after %v", took)
	}
	resume()
	successor := s.publisher()
	wait(t, "the change by the successor", func() bool { return log.has(c.ID, uint64(c.Version)) })
	wait(t, "watermark", func() bool { return successor.watermark() == s.lastID() })
}

// Kafka is down: the API works, no heartbeat claims that all is sent, and after
// its return everything goes in order.
func TestKafkaDown(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher()
	c := s.live(s.campaign(s.advertiser()))
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })

	resume := pauseKafka(t)
	down := time.Now()
	for range 3 {
		c = s.post(c, "pause")
		c = s.post(c, "resume")
	}
	sleep(3 * time.Second)
	if age := p.gauge("control_outbox_oldest_unpublished_seconds"); age < 2 {
		t.Errorf("age of the oldest %v", age)
	}
	if w := p.watermark(); w >= s.lastID() {
		t.Errorf("watermark %d with Kafka down", w)
	}
	up := time.Now()
	resume()
	wait(t, "all after the return", func() bool { return p.watermark() == s.lastID() })
	wait(t, "the last change", func() bool { return log.has(c.ID, uint64(c.Version)) })
	log.ordered(c.ID, c.Version)
	// No heartbeat was made while a change older than its period waited.
	for _, m := range log.heartbeats() {
		at := time.UnixMilli(m.update.GetHeartbeat().GetAtMs())
		if at.After(down.Add(time.Second)) && at.Before(up) {
			t.Errorf("a heartbeat of %v into the outage of %v", at.Sub(down), up.Sub(down))
		}
	}
	beats := len(log.heartbeats())
	wait(t, "heartbeats again", func() bool { return len(log.heartbeats()) > beats })
}

// A record that cannot be written makes the publisher lag: no heartbeats.
func TestNoHeartbeatsWhileLagging(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher()
	wait(t, "heartbeats", func() bool { return len(log.heartbeats()) > 0 })
	// Larger than Kafka takes.
	s.exec("INSERT INTO outbox (topic, key, payload) VALUES ('campaign.updates', 'x', convert_to(repeat('x', 2000000), 'UTF8'))")
	sleep(time.Second)
	before := len(log.heartbeats())
	sleep(2 * time.Second)
	if after := len(log.heartbeats()); after != before {
		t.Errorf("%d heartbeats while a record waits", after-before)
	}
	if !p.leads() || p.watermark() >= 1 {
		t.Errorf("leader %v, watermark %d", p.leads(), p.watermark())
	}
	s.exec("DELETE FROM outbox")
	wait(t, "heartbeats again", func() bool { return len(log.heartbeats()) > before })
}

func TestCleanup(t *testing.T) {
	s := newStand(t)
	s.exec(`INSERT INTO outbox (topic, key, payload, published_at)
SELECT 'campaign.updates', 'x', ''::bytea, now() - interval '25 hours' FROM generate_series(1, 12000)`)
	s.exec(`INSERT INTO outbox (topic, key, payload, published_at)
VALUES ('campaign.updates', 'x', ''::bytea, now() - interval '23 hours')`)
	// Old but not sent: stays until it is sent, then counts from that.
	s.exec(`INSERT INTO outbox (topic, key, payload, created_at)
VALUES ('campaign.updates', 'x', ''::bytea, now() - interval '48 hours')`)
	s.publisher()
	wait(t, "removal", func() bool { return s.count("SELECT count(*) FROM outbox") == 2 })
	wait(t, "the old one sent", func() bool {
		return s.count("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL") == 2
	})
}

func TestNewRefuses(t *testing.T) {
	s := newStand(t)
	for name, c := range map[string]change{
		"fence":     func(o *publish.Options) { o.Timing.Fence = o.Timing.Send },
		"brokers":   func(o *publish.Options) { o.Brokers = "" },
		"heartbeat": func(o *publish.Options) { o.Heartbeat = 0 },
		"poll":      func(o *publish.Options) { o.Timing.Poll = 0 },
	} {
		o := options(t, s.pool, prometheus.NewRegistry())
		c(&o)
		if _, err := publish.New(o); err == nil {
			t.Error(name)
		}
	}
	timing := publish.DefaultTiming()
	if timing.Fence <= timing.Send {
		t.Error("the default fence is too short")
	}
}

// A new leader writes nothing for the length of the fence: a write of the one it
// replaced may still be on its way.
func TestNewLeaderWaitsOutTheFence(t *testing.T) {
	s := newStand(t)
	var once sync.Once
	first := make(chan time.Time, 1)
	start := time.Now()
	s.publisher(func(o *publish.Options) {
		o.Timing.Fence = 3 * time.Second
		o.BeforeSend = func() { once.Do(func() { first <- time.Now() }) }
	})
	if took := (<-first).Sub(start); took < 3*time.Second {
		t.Errorf("the first write after %v", took)
	}
}

// A backlog of several batches: each one is confirmed, but while older changes
// still wait there is no heartbeat among them.
func TestNoHeartbeatsInTheMiddleOfABacklog(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher(func(o *publish.Options) {
		o.BeforeSend = func() { sleep(300 * time.Millisecond) } // longer than a heartbeat period
	})
	wait(t, "heartbeats", func() bool { return len(log.heartbeats()) > 0 })
	const records = 5000 // five batches
	s.exec(`INSERT INTO outbox (topic, key, payload, created_at)
SELECT 'campaign.updates', convert_to('x' || (i % 30), 'UTF8'), ''::bytea, now() - interval '1 minute'
FROM generate_series(1, $1::int) AS i`, records)
	wait(t, "the backlog", func() bool { return p.watermark() == records })
	beats := len(log.heartbeats())
	wait(t, "heartbeats again", func() bool { return len(log.heartbeats()) > beats })
	for partition := range int32(partitions) {
		var kinds []bool // true: of the backlog
		for _, m := range log.all() {
			if m.partition == partition {
				kinds = append(kinds, strings.HasPrefix(m.key, "x"))
			}
		}
		first, last := slices.Index(kinds, true), len(kinds)-1
		for last >= 0 && !kinds[last] {
			last--
		}
		if first < 0 || slices.Contains(kinds[first:last+1], false) {
			t.Errorf("partition %d: a heartbeat inside the backlog", partition)
		}
	}
}

// A stop does not wait for a write that a silent Kafka holds.
func TestStopWithAWriteInWork(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher(func(o *publish.Options) {
		o.Timing.Send, o.Timing.Fence = 10*time.Second, 11*time.Second
		o.Heartbeat = time.Hour // one heartbeat: the write in work is the change
	})
	wait(t, "the heartbeat", func() bool { return len(log.heartbeats()) == partitions })
	pauseKafka(t)
	s.campaign(s.advertiser())
	wait(t, "the write in work", func() bool { return p.gauge("control_outbox_oldest_unpublished_seconds") > 0.5 })
	start := time.Now()
	p.stop()
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("stopped after %v", took)
	}
}

// The answer to the check of the lock comes late. Meanwhile the lock is lost and
// a successor publishes newer versions: the write that the check was for must
// not follow them. The deadline of the write starts before the check.
func TestLateCheckOfTheLockDoesNotWrite(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	way := newProxy(t)
	var arm atomic.Bool
	first := s.publisher(s.lockThrough(way), func(o *publish.Options) {
		o.Heartbeat = time.Hour
		o.Timing.Retry = time.Minute
		// No check while a write runs: a late write that is slow would be
		// cancelled by it, and the old order would pass.
		o.Timing.Check = time.Minute
		o.BeforeCheck = func() {
			if arm.CompareAndSwap(true, false) {
				way.delay.Store(int64(3 * time.Second)) // above Send and Fence, below Query
			}
		}
	})
	c := s.live(s.campaign(s.advertiser()))
	// The first heartbeat follows the publication at once and has a check of
	// its own: only after it is the next check that of the pause.
	wait(t, "watermark", func() bool { return first.watermark() == s.lastID() })
	wait(t, "the heartbeat", func() bool { return len(log.heartbeats()) == partitions })

	arm.Store(true)
	changed := s.post(c, "pause")
	select {
	case <-way.held:
	case <-time.After(20 * time.Second):
		t.Fatal("no check of the lock before the write")
	}
	s.killLock()
	second := s.publisher()
	latest := s.post(changed, "resume")
	latest = s.post(latest, "pause")
	wait(t, "the successor", func() bool { return second.watermark() == s.lastID() })
	sleep(3 * time.Second) // the late answer arrives
	got := log.versions(c.ID)
	if at := slices.Index(got, uint64(latest.Version)); at < 0 || len(got) != at+1 {
		t.Errorf("versions %v: something followed the newest, %d", got, latest.Version)
	}
}

// A check of the lock that hangs while a write runs does not keep the producer
// of a write that has failed: it could send the batch again.
func TestProducerIsDroppedWhileTheCheckHangs(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	way := newProxy(t)
	dropped := make(chan time.Time, 16)
	var arm atomic.Bool
	p := s.publisher(s.lockThrough(way), func(o *publish.Options) {
		o.Heartbeat = time.Hour
		o.Dropped = func() { dropped <- time.Now() }
		// The next check after this one is the one in the write.
		o.BeforeSend = func() {
			if arm.CompareAndSwap(true, false) {
				way.delay.Store(int64(4 * time.Second))
			}
		}
	})
	wait(t, "the heartbeat", func() bool { return len(log.heartbeats()) == partitions })
	wait(t, "leader", p.leads)
	pauseKafka(t)
	arm.Store(true)
	start := time.Now()
	s.campaign(s.advertiser())
	select {
	case at := <-dropped:
		if took := at.Sub(start); took > 2500*time.Millisecond {
			t.Errorf("dropped after %v, the deadline of the write is 1 s", took)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("not dropped")
	}
}

type leaderships struct {
	logs
}

func (l *leaderships) count() int { return strings.Count(l.String(), "this instance leads") }

// A removal of old records that is slow, or fails, takes neither the leadership
// nor the time of the publication.
func TestSlowOrFailingCleanup(t *testing.T) {
	for name, body := range map[string]string{
		"slow":    "PERFORM pg_sleep(4);",
		"failing": "RAISE EXCEPTION 'no';",
	} {
		t.Run(name, func(t *testing.T) {
			s := newStand(t)
			log := follow(t, s.from)
			s.exec("CREATE FUNCTION hinder() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " + body + " RETURN NULL; END $$")
			s.exec("CREATE TRIGGER hinder BEFORE DELETE ON outbox FOR EACH STATEMENT EXECUTE FUNCTION hinder()")
			out := &leaderships{}
			s.publisher(func(o *publish.Options) {
				o.Timing.Query = time.Second
				o.Log = slog.New(slog.NewTextHandler(out, nil))
			})
			c := s.campaign(s.advertiser())
			wait(t, "the first change", func() bool { return log.has(c.ID, 1) })
			for range 3 {
				start := time.Now()
				c = s.post(c, "pause")
				c = s.post(c, "resume")
				wait(t, "the change", func() bool { return log.has(c.ID, uint64(c.Version)) })
				if took := time.Since(start); took > 900*time.Millisecond {
					t.Errorf("published after %v", took)
				}
				sleep(time.Second)
			}
			if n := out.count(); n != 1 {
				t.Errorf("%d leaderships", n)
			}
		})
	}
}

// The lock is checked before each write: an instance that lost it between the
// reading of outbox and the write sends nothing.
func TestNoWriteWithoutTheCheckOfTheLock(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	var arm atomic.Bool
	p := s.publisher(func(o *publish.Options) {
		o.Heartbeat = time.Hour
		o.Timing.Retry = time.Minute // it does not lead again within the test
		o.BeforeCheck = func() {
			if arm.CompareAndSwap(true, false) {
				s.killLock()
			}
		}
	})
	wait(t, "the heartbeat", func() bool { return len(log.heartbeats()) == partitions })
	arm.Store(true)
	c := s.campaign(s.advertiser())
	wait(t, "the loss", func() bool { return !arm.Load() && !p.leads() })
	sleep(time.Second)
	if got := log.versions(c.ID); len(got) != 0 {
		t.Errorf("versions %v written without the lock", got)
	}
}

// After a write that failed the next one has a producer of its own.
func TestProducerOfAFailedWriteIsDropped(t *testing.T) {
	s := newStand(t)
	var dropped atomic.Int32
	s.publisher(func(o *publish.Options) { o.Dropped = func() { dropped.Add(1) } })
	// Larger than Kafka takes.
	s.exec("INSERT INTO outbox (topic, key, payload) VALUES ('campaign.updates', 'x', convert_to(repeat('x', 2000000), 'UTF8'))")
	wait(t, "drops", func() bool { return dropped.Load() >= 2 })
}
