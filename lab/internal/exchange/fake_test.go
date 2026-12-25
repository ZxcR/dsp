package exchange

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/truth"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// asked is what the fake bidder reads of a request.
type asked struct {
	ID   string   `json:"id"`
	At   int      `json:"at"`
	Cur  []string `json:"cur"`
	Badv []string `json:"badv"`
	Imp  []struct {
		ID       string      `json:"id"`
		BidFloor json.Number `json:"bidfloor"`
		Banner   *struct {
			W int `json:"w"`
			H int `json:"h"`
		} `json:"banner"`
	} `json:"imp"`
	Site struct {
		Domain string `json:"domain"`
	} `json:"site"`
	User struct {
		BuyerUID string `json:"buyeruid"`
	} `json:"user"`
	Ext struct {
		SentMs int64 `json:"sent_ms"`
	} `json:"ext"`
	path string
	body string
}

const fakeToken = "EAGT8vDB0nw6i05fanuMnQ4yhS0uEbQ3k1cQmXo8mC9d7Yl0c3dWn5qk0a9pLxT1sVbN2mJ6hG4fD8eR3wQ7yU5iO1pAsDfGhJkLzXcVbNm1234567"

// bidFor is a correct answer of a bidder to q, with the price as text.
func bidFor(q *asked, price string) []byte {
	if q.Imp[0].Banner == nil {
		return nil
	}
	burl := `"burl":"https://t.example/v1/bill?p=${AUCTION_PRICE}&t=` + fakeToken + `",`
	if q.path == "/openrtb/lab-noburl" {
		burl = ""
	}
	cid := 1 + len(q.Site.Domain)%50
	return []byte(`{"id":"` + q.ID + `","cur":"` + q.Cur[0] + `","seatbid":[{"bid":[{` +
		`"id":"` + q.ID[:12] + "7" + q.ID[29:] + "8" + q.ID[17:] + `","impid":"1","price":` + price + `,` +
		`"nurl":"https://t.example/v1/win?p=${AUCTION_PRICE}&t=` + fakeToken + `",` + burl +
		`"adm":"<a href=\"https://t.example/v1/click?t=` + fakeToken + `\"></a><img src=\"https://t.example/v1/imp?t=` + fakeToken + `\">",` +
		`"adomain":["shop.example"],"cid":"` + strconv.Itoa(cid) + `","crid":"1",` +
		`"w":` + strconv.Itoa(q.Imp[0].Banner.W) + `,"h":` + strconv.Itoa(q.Imp[0].Banner.H) + `}]}]}`)
}

// behaviour is what the fake bidder does with one request.
type behaviour struct {
	delay  time.Duration
	status int // 0: 200 with a body, 204 without
	body   []byte
	err    error
	hang   bool
}

// bidder is a bidder in memory, so that its delays pass in the time of
// synctest. n counts the requests in the order of arrival.
type bidder struct {
	start time.Time
	do    func(q *asked, n int, since time.Duration) behaviour

	mu   sync.Mutex
	seen []asked
}

func (b *bidder) RoundTrip(req *http.Request) (*http.Response, error) {
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	var q asked
	if err := json.Unmarshal(raw, &q); err != nil {
		return nil, err
	}
	q.path, q.body = req.URL.Path, string(raw)
	b.mu.Lock()
	n := len(b.seen)
	b.seen = append(b.seen, q)
	b.mu.Unlock()
	var what behaviour
	if b.do != nil {
		what = b.do(&q, n, time.Since(b.start))
	} else {
		what.body = bidFor(&q, "100")
	}
	if what.hang {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	if what.delay > 0 {
		select {
		case <-time.After(what.delay):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	if what.err != nil {
		return nil, what.err
	}
	if what.status == 0 {
		what.status = http.StatusOK
		if what.body == nil {
			what.status = http.StatusNoContent
		}
	}
	return &http.Response{StatusCode: what.status, Body: io.NopCloser(bytes.NewReader(what.body))}, nil
}

// table is truth.auctions in memory.
type table struct {
	mu   sync.Mutex
	rows map[string][]truth.Row
	// fail says what Insert number n does: lose the rows, or store them and
	// report an error all the same.
	fail    func(n int) (lose, lie bool)
	inserts int
}

var errDown = errors.New("store is down")

func (s *table) Insert(_ context.Context, run string, rows []truth.Row) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inserts++
	lose, lie := false, false
	if s.fail != nil {
		lose, lie = s.fail(s.inserts)
	}
	if lose {
		return errDown
	}
	if s.rows == nil {
		s.rows = map[string][]truth.Row{}
	}
	s.rows[run] = append(s.rows[run], rows...)
	if lie {
		return errDown
	}
	return nil
}

func (s *table) Count(_ context.Context, run string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.rows[run])), nil
}

func (s *table) Present(_ context.Context, run string, ids []string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := uint64(0)
	for _, r := range s.rows[run] {
		if slices.Contains(ids, r.RequestID) {
			n++
		}
	}
	return n, nil
}

func (s *table) Totals(_ context.Context, run string) (truth.Totals, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var t truth.Totals
	for _, r := range s.rows[run] {
		t.Rows++
		switch r.Outcome {
		case truth.Won:
			t.Won++
			t.SpendMicros += r.ClearPriceMicros
		case truth.Invalid:
			t.Invalid++
		case truth.Timeout:
			t.Timeout++
		}
	}
	return t, nil
}

func (s *table) LastRun(context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := uint64(0)
	for run := range s.rows {
		if n, err := strconv.ParseUint(run, 10, 64); err == nil {
			last = max(last, n)
		}
	}
	return last, nil
}

// sorted are the rows of a run in the order of the requests.
func (s *table) sorted(run string) []truth.Row {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := slices.Clone(s.rows[run])
	slices.SortFunc(rows, func(a, b truth.Row) int { return bytes.Compare([]byte(a.RequestID), []byte(b.RequestID)) })
	return rows
}

func files(t testing.TB) *settings.Files {
	t.Helper()
	f, err := settings.Load("../../../configs", "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// small keeps a run of a test cheap.
var small = []string{"market.users=1000", "market.domains=200", "seed.campaigns=100", "seed.advertisers=20"}

// steady is a request for a short run of the scenario steady.
func steady(sets ...string) Request {
	return Request{
		Run: 1, Scenario: "steady",
		Set: slices.Concat(small, []string{"warmup=2s", "duration=10s", "load.rps=200"}, sets),
	}
}

func config(f *settings.Files, b *bidder, s *table) Config {
	return Config{
		Files: f, Store: s, Log: slog.New(slog.DiscardHandler), Now: time.Now, Target: "http://bidder:8080",
		Metrics: NewMetrics(), Transport: func() http.RoundTripper { return b }, PoolSize: 500,
	}
}

// do runs the request to its end.
func do(t *testing.T, cfg Config, req Request) *Result {
	t.Helper()
	m := NewManager(t.Context(), cfg)
	defer m.Close()
	return finish(t, m, req)
}

func finish(t *testing.T, m *Manager, req Request) *Result {
	t.Helper()
	if err := m.Start(req); err != nil {
		t.Fatal(err)
	}
	// Steps have no end of their own: a ramp that no longer stops must fail the
	// test and not hang it. The longest run of a test is a day of 10 minutes.
	limit := 11 * time.Minute
	if req.Scenario == "ramp" {
		limit = time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	if err := m.Wait(ctx); err != nil {
		t.Fatalf("the run did not end in %v: %v", limit, err)
	}
	res, err := m.Result()
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func marketOf(t *testing.T, run *settings.Run) *market.Model {
	t.Helper()
	m, err := market.New(run.Traffic, run.Keys.Seed.Campaigns)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// bubble runs a test in the fake time of synctest, with the settings read
// outside of it.
func bubble(t *testing.T, test func(t *testing.T, f *settings.Files)) {
	t.Helper()
	f := files(t)
	synctest.Test(t, func(t *testing.T) {
		// The fake time starts in 2000, when milliseconds still have 12 digits.
		<-time.After(time.Until(time.Date(2026, 1, 5, 12, 0, 0, 0, time.UTC)))
		test(t, f)
	})
}
