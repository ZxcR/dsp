package api_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/pgmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/api"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/keys"
	"dsp-lab/services/control/migrations"
)

const adminKey = "admin-key-of-the-tests-0123456789abcdef"

var exchanges = []config.Exchange{
	{ID: 1, Name: "a", Enabled: true, Currency: "RUB"},
	{ID: 2, Name: "b", Enabled: true, Currency: "RUB"},
}

type logBuffer struct {
	mu   sync.Mutex
	text strings.Builder
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.String()
}

type stand struct {
	t        *testing.T
	cfg      config.Postgres
	pool     *pgxpool.Pool
	files    *blob.Dir
	filesDir string
	url      string
	client   *http.Client
	logs     *logBuffer
	metrics  *prometheus.Registry
}

// needDatabase skips the test with -short and fails it without Docker.
func needDatabase(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker to start PostgreSQL (use -short to skip): %v", containerErr)
	}
}

// database creates an empty migrated database.
func database(t *testing.T) config.Postgres {
	t.Helper()
	needDatabase(t)
	cfg := emptyDatabase(t)
	if err := pgmigrate.Run(t.Context(), cfg, dbPassword, migrations.Files, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// emptyDatabase is a database without the migrations.
func emptyDatabase(t *testing.T) config.Postgres {
	t.Helper()
	cfg := config.Postgres{Addr: serverAddr, User: "postgres", Database: "postgres"}
	pool, err := db.Open(t.Context(), cfg, dbPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	cfg.Database = fmt.Sprintf("control_%d", databases.Add(1))
	if _, err := pool.Exec(t.Context(), "CREATE DATABASE "+cfg.Database); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// allowing returns a switch of the database of cfg: off, it refuses new
// connections and the ones it has are ended.
func allowing(t *testing.T, cfg config.Postgres) func(bool) {
	t.Helper()
	server := cfg
	server.Database = "postgres"
	root, err := db.Open(t.Context(), server, dbPassword)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(root.Close)
	return func(on bool) {
		t.Helper()
		if _, err := root.Exec(t.Context(),
			"ALTER DATABASE "+cfg.Database+" ALLOW_CONNECTIONS "+strconv.FormatBool(on)); err != nil {
			t.Fatal(err)
		}
		if on {
			return
		}
		if _, err := root.Exec(t.Context(),
			"SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE datname = $1", cfg.Database); err != nil {
			t.Fatal(err)
		}
	}
}

type option func(*api.Options)

func newStand(t *testing.T, options ...option) *stand {
	t.Helper()
	s := &stand{t: t, cfg: database(t), logs: &logBuffer{}, metrics: prometheus.NewRegistry(), filesDir: t.TempDir()}
	var err error
	if s.pool, err = db.Open(t.Context(), s.cfg, dbPassword); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.pool.Close)
	if err := keys.SetAdmin(t.Context(), s.pool, adminKey); err != nil {
		t.Fatal(err)
	}
	if s.files, err = blob.NewDir(s.filesDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.files.Close() })
	o := api.Options{
		Pool: s.pool, Files: s.files, Exchanges: exchanges, MaxBodyBytes: 4096, MaxUploadBytes: 1 << 20, PageSize: 3,
		Now: time.Now, Ready: func() bool { return true },
		Errors: obs.NewThrottle(slog.New(slog.NewJSONHandler(s.logs, nil))), Metrics: s.metrics,
	}
	for _, change := range options {
		change(&o)
	}
	server := httptest.NewServer(api.New(o))
	t.Cleanup(server.Close)
	s.url, s.client = server.URL, server.Client()
	return s
}

type reply struct {
	status int
	header http.Header
	body   string
}

func (s *stand) do(key, method, path, ifMatch, body string) reply {
	s.t.Helper()
	req, err := http.NewRequestWithContext(s.t.Context(), method, s.url+path, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if ifMatch != "" {
		req.Header.Set("If-Match", ifMatch)
	}
	res, err := s.client.Do(req)
	if err != nil {
		s.t.Error(err) // Error, not Fatal: also called by other goroutines
		return reply{}
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		s.t.Error(err)
	}
	return reply{res.StatusCode, res.Header, string(data)}
}

// ok does a request that must answer want and decodes the answer into T.
func ok[T any](s *stand, want int, key, method, path, ifMatch, body string) T {
	s.t.Helper()
	r := s.do(key, method, path, ifMatch, body)
	if r.status != want {
		s.t.Fatalf("%s %s: %d %s", method, path, r.status, r.body)
	}
	var v T
	if err := json.Unmarshal([]byte(r.body), &v); err != nil {
		s.t.Fatalf("%s %s: %v: %s", method, path, err, r.body)
	}
	return v
}

func (s *stand) advertiser(timezone string) api.Advertiser {
	s.t.Helper()
	return ok[api.Advertiser](s, 201, adminKey, "POST", "/v1/advertisers", "",
		`{"name":"a","timezone":"`+timezone+`"}`)
}

func (s *stand) key(advertiser int32) (string, int32) {
	s.t.Helper()
	key, id, err := keys.Create(s.t.Context(), s.pool, advertiser)
	if err != nil {
		s.t.Fatal(err)
	}
	return key, id
}

func campaignJSON(advertiser int32) string {
	return fmt.Sprintf(`{"advertiser_id":%d,"name":"c","goal":"cpm","goal_price_micros":100000000,`+
		`"max_bid_micros":1000000,"daily_budget_micros":5000000,"starts_at":"2030-01-07T12:00:00Z"}`, advertiser)
}

const creativeJSON = `{"width":300,"height":250,"image_url":"https://cdn.example/a.jpg",` +
	`"landing_url":"https://adv.example/","adomain":"adv.example"}`

func (s *stand) campaign(advertiser int32) catalog.Campaign {
	s.t.Helper()
	return ok[catalog.Campaign](s, 201, adminKey, "POST", "/v1/campaigns", "", campaignJSON(advertiser))
}

func tag(version int64) string { return fmt.Sprintf("%q", fmt.Sprint(version)) }

func campaignPath(id int32) string { return fmt.Sprintf("/v1/campaigns/%d", id) }

func (s *stand) get(id int32) catalog.Campaign {
	s.t.Helper()
	return ok[catalog.Campaign](s, 200, adminKey, "GET", campaignPath(id), "", "")
}

func (s *stand) count(query string, args ...any) int {
	s.t.Helper()
	var n int
	if err := s.pool.QueryRow(s.t.Context(), query, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *stand) exec(sql string) {
	s.t.Helper()
	if _, err := s.pool.Exec(s.t.Context(), sql); err != nil {
		s.t.Fatal(err)
	}
}

// messages are the records of the outbox with the key, in the order in which a
// publisher takes them.
func (s *stand) messages(key string) []*dspv1.CampaignUpdate {
	s.t.Helper()
	rows, err := s.pool.Query(s.t.Context(),
		"SELECT payload FROM outbox WHERE key = $1 AND topic = 'campaign.updates' AND published_at IS NULL ORDER BY id",
		[]byte(key))
	if err != nil {
		s.t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		s.t.Fatal(err)
	}
	out := make([]*dspv1.CampaignUpdate, len(payloads))
	for i, p := range payloads {
		out[i] = &dspv1.CampaignUpdate{}
		if err := proto.Unmarshal(p, out[i]); err != nil {
			s.t.Fatal(err)
		}
	}
	return out
}

// checkOutbox: the last message of the campaign is what GET shows now, and the
// versions of the messages go one by one.
func (s *stand) checkOutbox(id int32) *dspv1.Campaign {
	s.t.Helper()
	seen := s.get(id)
	advertiser := ok[api.Advertiser](s, 200, adminKey, "GET", fmt.Sprintf("/v1/advertisers/%d", seen.AdvertiserID), "", "")
	want := (&catalog.Record{Campaign: seen, Timezone: advertiser.Timezone, AdvertiserStatus: advertiser.Status}).Proto()
	all := s.messages(fmt.Sprintf("c%d", id))
	if len(all) == 0 {
		s.t.Fatal("no message")
	}
	for i, m := range all {
		if v := m.GetUpsert().GetVersion(); v != uint64(i+1) {
			s.t.Fatalf("message %d has version %d", i, v)
		}
	}
	got := all[len(all)-1].GetUpsert()
	if !proto.Equal(got, want) {
		s.t.Fatalf("outbox %v\nGET %v", got, want)
	}
	return got
}

// fileList are the files of the storage.
func (s *stand) fileList() []string {
	s.t.Helper()
	var out []string
	entries, err := os.ReadDir(s.filesDir + "/uploads/segments")
	if err != nil && !os.IsNotExist(err) {
		s.t.Fatal(err)
	}
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func (s *stand) read(key string) string {
	s.t.Helper()
	r, err := s.files.Open(context.Background(), key)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	if err != nil {
		s.t.Fatal(err)
	}
	return string(data)
}
