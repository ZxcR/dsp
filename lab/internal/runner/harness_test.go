package runner

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"go.uber.org/goleak"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/controltest"
	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/truth"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const configs = "../../../configs"

// stand is the whole system in memory: the real lab exchange over a fake table,
// a bidder, Docker Compose and the machine. Faults are set before a run.
type stand struct {
	t       *testing.T
	manager *exchange.Manager
	routes  *http.ServeMux
	table   *table

	// The bidder: what it does with a request, numbered from 0.
	answer func(n int, q *asked) reply
	// Faults of the stand.
	countShare   float64 // of the requests that the bidder counts
	noMetrics    bool
	noShedSeries bool
	cpuPerReq    time.Duration
	machine      func(m *machineState, since time.Duration)
	control      []float64
	restartAt    int    // the call of Containers from which a service is new
	restarted    string // that service; "" is the bidder
	logs         map[string]string
	failRestart  func(services []orch.Service) error
	failSeed     error
	ctl          *controltest.Control
	// pauseDelay is how long the bidder bids on after a pause; below zero: it
	// never learns of one. revive: an edit makes it bid again.
	pauseDelay time.Duration
	revive     bool
	// cids picks the campaign of the bid of request n; nil means campaign 7.
	cids func(n int) int
	// noTop and noBids: the exchange does not tell of the bids.
	noTop, noBids bool
	// noOther: no campaign bids in place of a paused one.
	noOther bool
	hangs   string // the call of the Orchestrator that never returns by itself
	onStart func()
	// stall is how long the status of the exchange takes, by the time since the
	// stand was made.
	stall func(since time.Duration) time.Duration

	mu        sync.Mutex
	started   time.Time
	requests  int
	shed      int
	calls     []string
	restarts  [][]orch.Service
	imports   []int // campaigns of each import
	lists     int
	controls  int
	traces    int
	deployed  map[string]deployed // what runs after a restart or a deployment
	built     map[string]string   // references that name another image now
	absent    []string            // references the machine has no image of
	exchanges []exchange.Request
}

// deployed is the image and the mark of the container of a service.
type deployed struct{ image, mark string }

type asked struct {
	ID  string   `json:"id"`
	Cur []string `json:"cur"`
	Imp []struct {
		Banner *struct {
			W int `json:"w"`
			H int `json:"h"`
		} `json:"banner"`
	} `json:"imp"`
	path string
}

type reply struct {
	delay time.Duration
	shed  bool // 204 and counted as shed
	nobid bool // 204 instead of a bid at 100 per thousand
	lost  bool // the connection fails
	body  string
}

func newStand(t *testing.T, change ...func(*exchange.Config)) *stand {
	t.Helper()
	files, err := settings.Load(configs, "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	s := &stand{t: t, table: &table{}, countShare: 1, cpuPerReq: 100 * time.Microsecond, control: []float64{1000},
		started: time.Now(), routes: http.NewServeMux(), ctl: controltest.New(time.Now)}
	cfg := exchange.Config{
		Files: files, Store: s.table, Log: slog.New(slog.DiscardHandler), Now: time.Now, Metrics: exchange.NewMetrics(),
		Target: "http://bidder:8080", PoolSize: 500,
		Transport: func() http.RoundTripper { return roundTrip(s.bid) },
	}
	for _, f := range change {
		f(&cfg)
	}
	s.manager = exchange.NewManager(t.Context(), cfg)
	t.Cleanup(s.manager.Close)
	s.manager.Routes(s.routes)
	return s
}

func (s *stand) runner(runs string) *Runner {
	return &Runner{
		Runs: runs, ConfigDir: configs, Profile: "laptop", Orch: s, Host: host.Host{FS: s}, Now: time.Now,
		Control: func(context.Context, []int) (host.Speed, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			v := s.control[min(s.controls, len(s.control)-1)]
			s.controls++
			if v < 0 {
				return host.Speed{}, fmt.Errorf("no affinity")
			}
			return host.Speed{Rate: v, Median: v / 2}, nil
		},
		HTTP:     &http.Client{Transport: roundTrip(s.admin)},
		Exchange: "http://exchange:9090", Bidder: "http://bidder:9090", Log: slog.New(slog.DiscardHandler),
		API: s.api(), CPUTime: func() (time.Duration, error) { return time.Since(s.started) / 100, nil },
	}
}

// api is the client of the fake control, in memory.
func (s *stand) api() *controlapi.Client {
	c := controlapi.New([]string{
		controlapi.URLSetting + "=http://control:8080", controlapi.AdminSetting + "=http://control:9090",
		controlapi.KeySetting + "=" + controltest.Key,
	}, roundTrip(s.admin))
	c.Import = func(ctx context.Context, list []*dspv1.Campaign) (*dspv1.ImportSummary, error) {
		if err := s.hang(ctx, "import"); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.calls = append(s.calls, "import")
		s.imports = append(s.imports, len(list))
		failed := s.failSeed
		s.mu.Unlock()
		if failed != nil {
			return nil, failed
		}
		return s.ctl.Import(ctx, list)
	}
	return c
}

// options of a short run.
func options(set ...string) Options {
	return Options{
		Scenario: "steady", RPS: 100, Duration: "30s",
		Set: append([]string{"warmup=5s", "seed.campaigns=100", "seed.advertisers=10"}, set...),
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func response(status int, body []byte) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(body)), Header: http.Header{}}
}

// admin serves the addresses of control and the admin addresses of the
// exchange and the bidder.
func (s *stand) admin(req *http.Request) (*http.Response, error) {
	if strings.HasPrefix(req.URL.Host, "control:") {
		w := httptest.NewRecorder()
		s.ctl.ServeHTTP(w, req)
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
		return response(w.Code, w.Body.Bytes()), nil
	}
	if req.URL.Host == "exchange:9090" {
		if (s.noTop && req.URL.Path == "/run/bids/top") || (s.noBids && req.URL.Path == "/run/bids") {
			return response(http.StatusServiceUnavailable, nil), nil
		}
		if req.Method == http.MethodPost && req.URL.Path == "/run" {
			data, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			var body exchange.Request
			if err := json.Unmarshal(data, &body); err != nil {
				return nil, err
			}
			s.mu.Lock()
			s.exchanges = append(s.exchanges, body)
			s.mu.Unlock()
			req.Body = io.NopCloser(bytes.NewReader(data))
			if s.onStart != nil {
				s.onStart()
			}
		}
		if s.stall != nil && req.Method == http.MethodGet && req.URL.Path == "/run" {
			if d := s.stall(time.Since(s.started)); d > 0 {
				<-time.After(d)
			}
		}
		w := httptest.NewRecorder()
		s.routes.ServeHTTP(w, req)
		return response(w.Code, w.Body.Bytes()), nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch req.URL.Path {
	case "/metrics":
		if s.noMetrics {
			return response(http.StatusServiceUnavailable, nil), nil
		}
		counted := int(float64(s.requests) * s.countShare)
		text := fmt.Sprintf("# TYPE bidder_requests_total counter\n"+
			"bidder_requests_total{exchange=\"a\"} %d\nbidder_requests_total{exchange=\"b\"} 0\n"+
			"process_cpu_seconds_total %g\n", counted, (time.Duration(counted) * s.cpuPerReq).Seconds())
		if !s.noShedSeries {
			text += fmt.Sprintf("bidder_nobid_total{exchange=\"a\",reason=\"shed\"} %d\n", s.shed)
		}
		return response(http.StatusOK, []byte(text)), nil
	case "/debug/flightrecorder":
		s.traces++
		return response(http.StatusOK, []byte("trace")), nil
	}
	return response(http.StatusNotFound, nil), nil
}

// bid is the bidder itself.
func (s *stand) bid(req *http.Request) (*http.Response, error) {
	var q asked
	data, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &q); err != nil {
		return nil, err
	}
	q.path = req.URL.Path
	s.mu.Lock()
	n := s.requests
	s.requests++
	what := reply{}
	if s.answer != nil {
		what = s.answer(n, &q)
	}
	if what.shed {
		s.shed++
	}
	s.mu.Unlock()
	if what.delay > 0 {
		select {
		case <-time.After(what.delay):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	cid := 7
	if s.cids != nil {
		if cid = s.cids(n); !s.bids(cid) {
			cid = s.other(n)
		}
		if cid == 0 {
			return response(http.StatusNoContent, nil), nil
		}
	}
	if what.lost {
		return nil, errors.New("connection reset by the test")
	}
	switch {
	case what.body != "":
		return response(http.StatusOK, []byte(what.body)), nil
	case !what.nobid && !what.shed && q.Imp[0].Banner != nil:
		return response(http.StatusOK, bytes.Replace(bidFor(&q), []byte(`"cid":"7"`),
			[]byte(`"cid":"`+strconv.Itoa(cid)+`"`), 1)), nil
	}
	return response(http.StatusNoContent, nil), nil
}

// bids says whether the bidder of the stand still bids on the campaign.
func (s *stand) bids(cid int) bool {
	c, ok := s.ctl.Get(uint32(cid))
	if !ok || c.PausedAt.IsZero() {
		return !ok || c.Status == "active"
	}
	if s.pauseDelay < 0 || (s.revive && c.Edits > 0 && time.Since(c.PausedAt) > s.pauseDelay+time.Second) {
		return true
	}
	return time.Since(c.PausedAt) <= s.pauseDelay
}

// other is a campaign that is not one of the most active.
func (s *stand) other(n int) int {
	if s.noOther {
		return 0
	}
	total, _ := s.ctl.Count()
	for k := range total {
		if cid := 1 + (n+k)%total; s.bids(cid) && cid > 5 {
			return cid
		}
	}
	return 0
}

func bidFor(q *asked) []byte {
	token := "E" + strings.Repeat("Ab3_", 28) + "x"
	burl := `"burl":"https://t.example/v1/bill?p=${AUCTION_PRICE}&t=` + token + `",`
	if q.path == "/openrtb/lab-noburl" {
		burl = ""
	}
	return []byte(`{"id":"` + q.ID + `","cur":"` + q.Cur[0] + `","seatbid":[{"bid":[{` +
		`"id":"` + q.ID[:12] + "7" + q.ID[29:] + "8" + q.ID[17:] + `","impid":"1","price":100,` +
		`"nurl":"https://t.example/v1/win?p=${AUCTION_PRICE}&t=` + token + `",` + burl +
		`"adm":"<a href=\"https://t.example/v1/click?t=` + token + `\"></a><img src=\"https://t.example/v1/imp?t=` + token + `\">",` +
		`"adomain":["shop.example"],"cid":"7","crid":"1",` +
		`"w":` + strconv.Itoa(q.Imp[0].Banner.W) + `,"h":` + strconv.Itoa(q.Imp[0].Banner.H) + `}]}]}`)
}

// The stand is the Orchestrator.

func (s *stand) Containers(ctx context.Context) ([]orch.Container, error) {
	if err := s.hang(ctx, "containers"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists++
	s.calls = append(s.calls, "containers")
	started := "t0"
	if s.restartAt > 0 && s.lists >= s.restartAt {
		started = "t1"
	}
	var out []orch.Container
	for _, name := range []string{"bidder", "clickhouse", "control", "kafka", "lab"} {
		c := orch.Container{Service: name, ID: name + "1", Image: "dsp-" + name + ":v1", ImageID: "sha256:" + name, Started: "t0"}
		if name == cmp.Or(s.restarted, "bidder") {
			c.Started = started
		}
		if d, ok := s.deployed[name]; ok {
			c.Image, c.Mark = d.image, d.mark
			c.ImageID = imageID(d.image)
		}
		out = append(out, c)
	}
	return out, nil
}

// hang blocks the named call until its context is over.
func (s *stand) hang(ctx context.Context, call string) error {
	if s.hangs != call {
		return nil
	}
	<-ctx.Done()
	return fmt.Errorf("docker compose: %w", ctx.Err())
}

// imageID is what a reference named when its container was made: an id names
// itself.
func imageID(ref string) string {
	if strings.HasPrefix(ref, "sha256:") {
		return ref
	}
	name, tag, _ := strings.Cut(strings.TrimPrefix(ref, "dsp-"), ":")
	if tag != "v1" {
		name += "-" + tag
	}
	return "sha256:" + name
}

func (s *stand) ImageID(_ context.Context, ref string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.Contains(s.absent, ref) {
		return "", fmt.Errorf("no image %s on this machine", ref)
	}
	if id, ok := s.built[ref]; ok {
		return id, nil
	}
	return imageID(ref), nil
}

// Restart takes the services as they are asked for. One that fails has made
// the containers of the replacements, but not the way back.
func (s *stand) Restart(ctx context.Context, services []orch.Service) error {
	if err := s.hang(ctx, "restart"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, len(services))
	marked := false
	for i, x := range services {
		names[i] = x.Name
		marked = marked || x.Mark != ""
	}
	s.calls = append(s.calls, "restart "+strings.Join(names, ","))
	s.restarts = append(s.restarts, slices.Clone(services))
	var failed error
	if s.failRestart != nil {
		failed = s.failRestart(services)
	}
	if failed != nil && !marked {
		return failed
	}
	for _, x := range services {
		if s.deployed == nil {
			s.deployed = map[string]deployed{}
		}
		s.deployed[x.Name] = deployed{x.Image, x.Mark}
	}
	return failed
}

func (s *stand) RunOnce(context.Context, orch.Service, []string) error {
	s.t.Error("nothing runs a one-off service any more")
	return nil
}

func (s *stand) Logs(ctx context.Context, service string, _ time.Time) ([]byte, error) {
	if err := s.hang(ctx, "logs"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "logs "+service)
	text, ok := s.logs[service]
	if ok && text == "unreadable" {
		return nil, fmt.Errorf("docker compose logs: exit status 1")
	}
	return []byte(text), nil
}

// machineState is what the fake /proc and cgroups say since the stand was made.
type machineState struct {
	swap  uint64
	cores []time.Duration // busy
	// ticksSeen is the part of the busy time that the columns of user time
	// have: the ticks miss the rest, idle does not.
	ticksSeen           float64
	ctrSwap             map[string]uint64 // pswpout of a container
	idleMore            []time.Duration   // idle time that no clock accounts for
	cpu                 map[string]time.Duration
	atLimit             map[string]uint64
	bidderCPUs, labCPUs string
	missing             string // a file that cannot be read
}

// Open makes the files anew at each read. By default the bidder uses half of
// its cores, lab a tenth, and nobody else anything on them.
func (s *stand) Open(name string) (fs.File, error) {
	s.mu.Lock()
	since := time.Since(s.started)
	m := &machineState{
		cores: make([]time.Duration, 8), cpu: map[string]time.Duration{}, atLimit: map[string]uint64{},
		ticksSeen: 1, ctrSwap: map[string]uint64{}, idleMore: make([]time.Duration, 8),
		bidderCPUs: "0-1", labCPUs: "2-3",
	}
	m.cpu["bidder1"], m.cpu["lab1"] = since, since/5
	m.cores[0], m.cores[1], m.cores[2], m.cores[3] = since/2, since/2, since/10, since/10
	if s.machine != nil {
		s.machine(m, since)
	}
	s.mu.Unlock()

	files := fstest.MapFS{}
	put := func(name, format string, args ...any) {
		files[name] = &fstest.MapFile{Data: fmt.Appendf(nil, format, args...)}
	}
	put("proc/vmstat", "pswpin 100\npswpout %d\n", 200+m.swap)
	put("proc/cpuinfo", "model name\t: Fake CPU\n")
	stat := "cpu 0 0 0 0 0 0 0 0\n"
	for i, busy := range m.cores {
		user := time.Duration(float64(busy) * m.ticksSeen)
		stat += fmt.Sprintf("cpu%d %d 0 0 %d 0 0 0 0\n", i, user/host.Tick, (since-busy+m.idleMore[i])/host.Tick)
		pair := fmt.Sprintf("%d-%d\n", i&^1, i|1)
		put(fmt.Sprintf("sys/devices/system/cpu/cpu%d/topology/thread_siblings_list", i), "%s", pair)
	}
	put("proc/stat", "%s", stat)
	for id, cpus := range map[string]string{
		"bidder1": m.bidderCPUs, "lab1": m.labCPUs, "kafka1": "6-7", "clickhouse1": "6-7", "control1": "4-5",
	} {
		dir := "sys/fs/cgroup/docker/" + id
		put(dir+"/cpu.stat", "usage_usec %d\n", m.cpu[id].Microseconds())
		put(dir+"/memory.events", "max %d\noom 0\noom_kill 0\n", m.atLimit[id])
		put(dir+"/memory.current", "%d\n", 100<<20)
		put(dir+"/memory.stat", "anon 1\npswpin 0\npswpout %d\n", m.ctrSwap[id])
		put(dir+"/cpuset.cpus.effective", "%s\n", cpus)
	}
	delete(files, m.missing)
	return files.Open(name)
}

// table is truth.auctions in memory.
type table struct {
	mu   sync.Mutex
	hide string // "row" or "won": the totals miss one
	rows map[string][]truth.Row
	lose bool // the table takes rows and keeps none
	down string
}

func (t *table) Insert(_ context.Context, run string, rows []truth.Row) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.rows == nil {
		t.rows = map[string][]truth.Row{}
	}
	if !t.lose {
		t.rows[run] = append(t.rows[run], rows...)
	}
	return nil
}

func (t *table) Count(_ context.Context, run string) (uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return uint64(len(t.rows[run])), nil
}

func (t *table) Present(context.Context, string, []string) (uint64, error) { return 0, nil }

func (t *table) Totals(_ context.Context, run string) (truth.Totals, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out truth.Totals
	if t.down == "totals" {
		return out, fmt.Errorf("store is down")
	}
	for _, r := range t.rows[run] {
		out.Rows++
		switch r.Outcome {
		case truth.Won:
			out.Won++
			out.SpendMicros += r.ClearPriceMicros
		case truth.Invalid:
			out.Invalid++
		case truth.Timeout:
			out.Timeout++
		}
	}
	switch t.hide {
	case "row":
		out.Rows--
	case "won":
		out.Won--
	}
	return out, nil
}

func (t *table) LastRun(context.Context) (uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.down == "last-run" {
		return 0, fmt.Errorf("store is down")
	}
	last := uint64(0)
	for run := range t.rows {
		n, err := strconv.ParseUint(run, 10, 64)
		if err == nil {
			last = max(last, n)
		}
	}
	return last, nil
}
