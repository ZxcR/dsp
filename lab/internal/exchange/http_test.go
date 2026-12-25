package exchange

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// A real bidder on a socket that answers nobody until it holds 300 requests at
// once: connections that are limited would never let it get there.
func TestConnectionsDoNotLimitTheLoad(t *testing.T) {
	const together = 300
	var (
		mu      sync.Mutex
		now     int
		reached bool
		paths   = map[string]bool{}
		full    = make(chan struct{})
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		paths[r.URL.RequestURI()] = true
		// The requests held at once, not all that have ever come.
		if now++; now == together && !reached {
			reached = true
			close(full)
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			now--
			mu.Unlock()
		}()
		select {
		case <-full:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))
	defer server.Close()

	s := &table{}
	res := do(t, Config{
		Files: files(t), Store: s, Log: slog.New(slog.DiscardHandler), Now: time.Now, Target: server.URL,
		Metrics: NewMetrics(), PoolSize: 100,
	}, Request{
		Run: 1, Scenario: "steady",
		Set: append([]string{"warmup=1ms", "duration=1s", "load.rps=600"}, small...),
	})
	select {
	case <-full:
	default:
		t.Fatalf("never %d requests at once: %+v", together, res.Total.Counts)
	}
	if !paths["/openrtb/lab-main"] || !paths["/openrtb/lab-noburl"] || len(paths) != 2 {
		t.Error("paths", paths)
	}
	// What a loaded machine does to the latency is no business of this test.
	if res.Total.Sent < together || res.Total.Invalid != 0 || res.Truth.InTable != res.Total.Sent {
		t.Errorf("%+v %+v", res.Total.Counts, res.Truth)
	}
}

func TestControl(t *testing.T) {
	cfg := config(files(t), &bidder{}, &table{})
	cfg.Transport = nil
	cfg.Target = "http://127.0.0.1:1"
	m := NewManager(t.Context(), cfg)
	defer m.Close()
	mux := http.NewServeMux()
	m.Routes(mux)
	call := func(method, path, body string) (int, string) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body)))
		return w.Code, w.Body.String()
	}
	expect := func(method, path, body string, code int, part string) {
		t.Helper()
		got, text := call(method, path, body)
		if got != code || !strings.Contains(text, part) {
			t.Errorf("%s %s %s: %d %s, want %d with %q", method, path, body, got, text, code, part)
		}
	}
	expect("GET", "/run", "", 200, `"state":"idle"`)
	expect("GET", "/run/result", "", 404, "no run")
	expect("POST", "/run/stop", "", 404, "no run")
	expect("POST", "/run", "{", 400, "error")
	expect("POST", "/run", `{"run":1,"scenario":"steady","sed":2}`, 400, "sed")
	expect("POST", "/run", `{"run":1,"scenario":"steady"}{}`, 400, "one JSON object")
	expect("POST", "/run", `{"run":1,"scenario":"nope"}`, 400, "nope")

	// The table, as lab run asks it.
	expect("GET", "/truth/last-run", "", 200, `{"run":0}`)
	expect("GET", "/truth/totals", "", 400, "run_id")
	expect("GET", "/truth/totals?run_id=12", "", 200, `"rows":0`)

	start := `{"run":7,"run_id":"r7","scenario":"steady","seed":5,"set":["duration=1h","market.users=1000",` +
		`"market.domains=200","seed.campaigns=100"]}`
	expect("POST", "/run", start, 202, `"run_id":"r7"`)
	expect("POST", "/run", start, 409, "going on")
	expect("GET", "/run/result", "", 409, "going on")
	expect("POST", "/run/stop", "", 202, "state")
	if err := m.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	code, text := call("GET", "/run/result", "")
	var res Result
	if err := json.Unmarshal([]byte(text), &res); err != nil || code != 200 {
		t.Fatal(code, err, text)
	}
	if res.State != StateDone || !res.Stopped || res.Seed != 5 || res.RunID != "r7" || res.Campaigns != 100 {
		t.Errorf("%+v", res.Status)
	}
	m.Close()
	expect("POST", "/run", start, 503, "closed")
}
