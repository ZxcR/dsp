package publish_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/migrate/pgmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/api"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/keys"
	"dsp-lab/services/control/internal/publish"
	"dsp-lab/services/control/migrations"
)

const (
	adminKey  = "admin-key-of-the-tests-0123456789abcdef"
	heartbeat = 200 * time.Millisecond
)

var exchanges = []config.Exchange{{ID: 1, Name: "a", Enabled: true, Currency: "RUB"}}

var databases atomic.Int64

func quick() publish.Timing {
	return publish.Timing{
		Poll: 20 * time.Millisecond, Retry: 100 * time.Millisecond, Send: time.Second,
		Check: 100 * time.Millisecond, Query: 5 * time.Second, Fence: 1300 * time.Millisecond,
		Cleanup: 200 * time.Millisecond,
	}
}

type stand struct {
	t    *testing.T
	cfg  config.Postgres
	pool *pgxpool.Pool
	url  string
	from map[int32]int64 // the ends of the partitions when the test began
}

func newStand(t *testing.T) *stand {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker (use -short to skip): %v", containerErr)
	}
	s := &stand{t: t, cfg: config.Postgres{Addr: postgresAddr, User: "postgres", Database: "postgres"}}
	root, err := db.Open(t.Context(), s.cfg, dbPassword)
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.Database = fmt.Sprintf("control_%d", databases.Add(1))
	_, err = root.Exec(t.Context(), "CREATE DATABASE "+s.cfg.Database)
	root.Close()
	if err != nil {
		t.Fatal(err)
	}
	quiet := slog.New(slog.DiscardHandler)
	if err := pgmigrate.Run(t.Context(), s.cfg, dbPassword, migrations.Files, quiet); err != nil {
		t.Fatal(err)
	}
	if s.pool, err = db.Open(t.Context(), s.cfg, dbPassword); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.pool.Close)
	if err := keys.SetAdmin(t.Context(), s.pool, adminKey); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(api.New(api.Options{
		Pool: s.pool, Exchanges: exchanges, MaxBodyBytes: 65536, MaxUploadBytes: 1 << 20, PageSize: 10,
		Now: time.Now, Ready: func() bool { return true }, Errors: obs.NewThrottle(quiet),
		Metrics: prometheus.NewRegistry(),
	}))
	t.Cleanup(server.Close)
	s.url = server.URL
	s.from = ends(t)
	return s
}

func ends(t *testing.T) map[int32]int64 {
	t.Helper()
	producer, err := kafka.NewProducer(brokers, kafka.CampaignUpdates)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	defer func() { _ = producer.Close(ctx) }()
	got, err := producer.PartitionEnds(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func (s *stand) request(method, path, ifMatch, body string, want int, into any) {
	s.t.Helper()
	req, err := http.NewRequestWithContext(s.t.Context(), method, s.url+path, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminKey)
	if ifMatch != "" {
		req.Header.Set("If-Match", ifMatch)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != want {
		s.t.Fatalf("%s %s: %d %s %v", method, path, res.StatusCode, data, err)
	}
	if into != nil {
		if err := json.Unmarshal(data, into); err != nil {
			s.t.Fatal(err)
		}
	}
}

func (s *stand) advertiser() int32 {
	s.t.Helper()
	var a api.Advertiser
	s.request("POST", "/v1/advertisers", "", `{"name":"a","timezone":"Europe/Moscow"}`, 201, &a)
	return a.ID
}

func (s *stand) campaignAt(advertiser int32, starts, ends time.Time) catalog.Campaign {
	s.t.Helper()
	end := "null"
	if !ends.IsZero() {
		end = `"` + ends.UTC().Format(time.RFC3339) + `"`
	}
	var c catalog.Campaign
	s.request("POST", "/v1/campaigns", "", fmt.Sprintf(`{"advertiser_id":%d,"name":"c","goal":"cpm",`+
		`"goal_price_micros":100000000,"max_bid_micros":1000000,"daily_budget_micros":5000000,"starts_at":%q,`+
		`"ends_at":%s}`, advertiser, starts.UTC().Format(time.RFC3339), end), 201, &c)
	return c
}

func (s *stand) campaign(advertiser int32) catalog.Campaign {
	s.t.Helper()
	return s.campaignAt(advertiser, time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), time.Time{})
}

func (s *stand) get(id int32) catalog.Campaign {
	s.t.Helper()
	var c catalog.Campaign
	s.request("GET", fmt.Sprintf("/v1/campaigns/%d", id), "", "", 200, &c)
	return c
}

func (s *stand) post(c catalog.Campaign, action string) catalog.Campaign {
	s.t.Helper()
	var got catalog.Campaign
	s.request("POST", fmt.Sprintf("/v1/campaigns/%d/%s", c.ID, action),
		strconv.Quote(strconv.FormatInt(s.get(c.ID).Version, 10)), "", 200, &got)
	return got
}

// live makes the campaign one that bids: an approved creative and resume.
func (s *stand) live(c catalog.Campaign) catalog.Campaign {
	s.t.Helper()
	var creative catalog.Creative
	s.request("POST", fmt.Sprintf("/v1/campaigns/%d/creatives", c.ID),
		strconv.Quote(strconv.FormatInt(s.get(c.ID).Version, 10)),
		`{"width":300,"height":250,"image_url":"https://cdn.example/a.jpg",`+
			`"landing_url":"https://adv.example/","adomain":"adv.example"}`, 201, &creative)
	s.request("POST", fmt.Sprintf("/v1/creatives/%d/moderate", creative.ID),
		strconv.Quote(strconv.FormatInt(s.get(c.ID).Version, 10)), `{"status":"approved"}`, 200, nil)
	return s.post(c, "resume")
}

func (s *stand) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := s.pool.Exec(s.t.Context(), sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stand) count(sql string, args ...any) int64 {
	s.t.Helper()
	var n int64
	if err := s.pool.QueryRow(s.t.Context(), sql, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *stand) lastID() int64 {
	return s.count("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM outbox_id_seq")
}

// publisher is one running instance.
type publisher struct {
	t       *testing.T
	metrics *prometheus.Registry
	stop    func()
}

type change func(*publish.Options)

func options(t *testing.T, pool *pgxpool.Pool, metrics *prometheus.Registry) publish.Options {
	quiet := slog.New(slog.DiscardHandler)
	return publish.Options{
		Connect: pool.Config().ConnConfig, Query: pool, Brokers: brokers, Heartbeat: heartbeat, Timing: quick(),
		Now: time.Now, Log: quiet, Errors: obs.NewThrottle(quiet), Metrics: metrics,
	}
}

func (s *stand) publisher(changes ...change) *publisher {
	s.t.Helper()
	p := &publisher{t: s.t, metrics: prometheus.NewRegistry()}
	o := options(s.t, s.pool, p.metrics)
	for _, c := range changes {
		c(&o)
	}
	instance, err := publish.New(o)
	if err != nil {
		s.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		instance.Run(ctx)
	}()
	p.stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			s.t.Error("the publisher did not stop")
		}
	}
	s.t.Cleanup(p.stop)
	return p
}

func metric(t *testing.T, registry *prometheus.Registry, name string) *dto.Metric {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == name {
			return f.GetMetric()[0]
		}
	}
	t.Fatalf("no metric %s", name)
	return nil
}

func (p *publisher) gauge(name string) float64 {
	return metric(p.t, p.metrics, name).GetGauge().GetValue()
}

func (p *publisher) leads() bool      { return p.gauge("control_publisher_leader") == 1 }
func (p *publisher) watermark() int64 { return int64(p.gauge("control_outbox_published_id")) }

func wait(t *testing.T, what string, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for !done() {
		pause := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Fatalf("no %s", what)
		case <-pause.C:
		}
	}
}

// sleep waits where there is nothing to observe: that something does not
// happen.
func sleep(d time.Duration) { <-time.After(d) }

type message struct {
	partition int32
	key       string
	update    *dspv1.CampaignUpdate
}

// tail reads the topic from the given offsets on.
type tail struct {
	t    *testing.T
	mu   sync.Mutex
	msgs []message
}

func follow(t *testing.T, from map[int32]int64) *tail {
	t.Helper()
	l := &tail{t: t}
	reader, err := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: kafka.CampaignUpdates, Offsets: from, Registerer: prometheus.NewRegistry(),
		Handle: func(_ context.Context, batch []kafka.Message) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			for _, m := range batch {
				u := &dspv1.CampaignUpdate{}
				if err := proto.Unmarshal(m.Value, u); err != nil {
					return err
				}
				l.msgs = append(l.msgs, message{m.Partition, string(m.Key), u})
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- reader.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("reader: %v", err)
		}
	})
	return l
}

func (l *tail) all() []message {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.msgs)
}

// versions of the messages of a campaign, in the order of the log.
func (l *tail) versions(id int32) (out []uint64) {
	for _, m := range l.all() {
		if m.key == fmt.Sprintf("c%d", id) {
			out = append(out, m.update.GetUpsert().GetVersion())
		}
	}
	return out
}

func (l *tail) heartbeats() (out []message) {
	for _, m := range l.all() {
		if m.key == "hb" {
			out = append(out, m)
		}
	}
	return out
}

func (l *tail) has(id int32, version uint64) bool { return slices.Contains(l.versions(id), version) }

// ordered: every version up to the last one comes first in its order, and the
// last message of the campaign, the one compaction keeps, is the newest. A write
// that was repeated shows as a run of older versions before newer ones: the
// readers skip those (TZ 6.2).
func (l *tail) ordered(id int32, last int64) {
	l.t.Helper()
	got := l.versions(id)
	var first []uint64
	for _, v := range got {
		if !slices.Contains(first, v) {
			first = append(first, v)
		}
	}
	if !slices.IsSorted(first) || len(first) != int(last) || got[len(got)-1] != uint64(last) {
		l.t.Errorf("campaign %d: versions %v, want 1 to %d in order", id, got, last)
	}
}

// proxy is a TCP way to PostgreSQL that a test can cut.
type proxy struct {
	listener net.Listener
	mu       sync.Mutex
	conns    []net.Conn
	cutOff   bool
	wg       sync.WaitGroup
	// Set: the answer to the next "SELECT 1", the check of the lock, comes
	// that much later. held is told when it starts to wait.
	delay atomic.Int64
	held  chan struct{}
	// Set: what runs before the next piece of a client that holds text is
	// passed to the server.
	trap atomic.Pointer[trap]
}

type trap struct {
	text []byte
	do   func()
}

func newProxy(t *testing.T) *proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{listener: l, held: make(chan struct{}, 1)}
	p.wg.Go(func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", postgresAddr)
			p.mu.Lock()
			if err != nil || p.cutOff {
				_ = in.Close()
				if out != nil {
					_ = out.Close()
				}
				p.mu.Unlock()
				continue
			}
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			var slow atomic.Int64
			p.wg.Go(func() { // server to client, in order
				pipe(in, out, func([]byte) {
					if d := slow.Swap(0); d != 0 {
						p.held <- struct{}{}
						sleep(time.Duration(d))
					}
				})
			})
			p.wg.Go(func() { // client to server
				pipe(out, in, func(b []byte) {
					if t := p.trap.Load(); t != nil && bytes.Contains(b, t.text) && p.trap.CompareAndSwap(t, nil) {
						t.do()
					}
					if bytes.Contains(b, []byte("SELECT 1\x00")) {
						if d := p.delay.Swap(0); d != 0 {
							slow.Store(d)
						}
					}
				})
			})
		}
	})
	t.Cleanup(func() {
		_ = l.Close()
		p.cut()
		p.wg.Wait()
	})
	return p
}

// pipe copies from one connection to the other, showing each piece to see
// before it is passed on, and closes the receiving side at the end.
func pipe(to, from net.Conn, see func([]byte)) {
	defer func() { _ = to.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			see(buf[:n])
			if _, err := to.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cutOff = true
	for _, c := range p.conns {
		_ = c.Close()
	}
}

// lockThrough makes only the connection of the lock go by the proxy.
func (s *stand) lockThrough(p *proxy) change {
	return func(o *publish.Options) {
		cfg := o.Connect.Copy()
		host, port, err := net.SplitHostPort(p.listener.Addr().String())
		if err != nil {
			s.t.Fatal(err)
		}
		n, err := strconv.Atoi(port)
		if err != nil {
			s.t.Fatal(err)
		}
		cfg.Host, cfg.Port = host, uint16(n)
		o.Connect = cfg
	}
}

// through makes the publisher reach its database by the proxy only.
func (s *stand) through(p *proxy) change {
	return func(o *publish.Options) {
		cfg := s.cfg
		cfg.Addr = p.listener.Addr().String()
		pool, err := db.Open(s.t.Context(), cfg, dbPassword)
		if err != nil {
			s.t.Fatal(err)
		}
		s.t.Cleanup(pool.Close)
		o.Connect, o.Query = pool.Config().ConnConfig, pool
	}
}

// killLock ends the backend that holds the lock.
func (s *stand) killLock() {
	s.t.Helper()
	if n := s.count(`SELECT count(*) FROM (SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory'
    AND database = (SELECT oid FROM pg_database WHERE datname = current_database())) AS t`); n != 1 {
		s.t.Fatalf("%d holders of the lock", n)
	}
}
