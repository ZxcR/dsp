package exchange

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"dsp-lab/lab/internal/settings"
)

// A run of a scenario that pauses campaigns keeps their bids, the warm-up and
// the late ones included, with the moment of the request.
func TestBidsByCampaign(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{start: time.Now(), do: func(q *asked, n int, _ time.Duration) behaviour {
			switch {
			case n%10 == 0:
				return behaviour{delay: time.Second, body: bidFor(q, "1000")} // late
			case n%97 == 1:
				return behaviour{status: http.StatusOK, body: []byte("{")}
			}
			return behaviour{body: bidFor(q, "1000")}
		}}
		m := NewManager(t.Context(), config(f, b, &table{}))
		defer m.Close()
		if _, _, err := m.TopBids(1); err == nil {
			t.Error("bids before a run")
		}
		req := steady("control.pause.at=1s", "control.pause.campaigns=3")
		req.Scenario = "updates"
		began := time.Now()
		res := finish(t, m, req)
		runID, top, err := m.TopBids(100)
		if err != nil || runID != "1" || len(top) < 2 {
			t.Fatal(runID, len(top), err)
		}
		total := 0
		ids := []uint32{}
		for i, c := range top {
			total += c.Bids
			ids = append(ids, c.Campaign)
			if i > 0 && c.Bids > top[i-1].Bids {
				t.Fatal("not by the number of bids", top)
			}
		}
		got, err := m.BidsOf(ids)
		if err != nil {
			t.Fatal(err)
		}
		kept := 0
		for i, c := range got.Campaigns {
			kept += len(c.Bids)
			if len(c.Bids) != top[i].Bids {
				t.Fatal("campaign", c.Campaign, len(c.Bids), top[i].Bids)
			}
			for _, bid := range c.Bids {
				if at := time.UnixMicro(bid.SentUs); at.Before(began) || at.After(time.Now()) || len(bid.ID) != 32 ||
					bid.SentUs > got.LastBidUs {
					t.Fatal(bid)
				}
			}
		}
		// Every request with a banner and a whole answer is there, late ones too.
		sent := int(res.Total.Sent + res.Warmup.Sent)
		if kept != total || total < sent/2 || uint64(total) <= res.Total.Won+res.Total.Lost+res.Warmup.Won+res.Warmup.Lost {
			t.Error(total, "bids of", sent)
		}
		if got.InvalidSentUs == 0 || got.LastSentUs < got.LastBidUs || got.LastSentUs < got.InvalidSentUs {
			t.Errorf("%d %d %d", got.LastSentUs, got.LastBidUs, got.InvalidSentUs)
		}

		mux := http.NewServeMux()
		m.Routes(mux)
		get := func(path string) (int, string) {
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			return w.Code, w.Body.String()
		}
		code, body := get("/run/bids/top?n=2")
		var answered struct {
			Campaigns []Count `json:"campaigns"`
		}
		if err := json.Unmarshal([]byte(body), &answered); err != nil || code != 200 || len(answered.Campaigns) != 2 ||
			answered.Campaigns[0] != top[0] {
			t.Error(code, body, err)
		}
		code, body = get("/run/bids?campaigns=" + strconv.Itoa(int(ids[0])) + ",999999")
		var both Bids
		if err := json.Unmarshal([]byte(body), &both); err != nil || code != 200 || len(both.Campaigns) != 2 ||
			len(both.Campaigns[0].Bids) != top[0].Bids || len(both.Campaigns[1].Bids) != 0 {
			t.Error(code, len(body), err)
		}
		for _, path := range []string{"/run/bids/top", "/run/bids/top?n=0", "/run/bids", "/run/bids?campaigns=1,x"} {
			if code, _ := get(path); code != http.StatusBadRequest {
				t.Error(path, code)
			}
		}
	})
}

// A request without an answer is kept with its moment: its bid is not seen.
func TestUnansweredRequests(t *testing.T) {
	bubble(t, func(t *testing.T, f *settings.Files) {
		b := &bidder{start: time.Now(), do: func(q *asked, n int, _ time.Duration) behaviour {
			if n%7 == 0 {
				return behaviour{err: errors.New("connection reset by the test")}
			}
			return behaviour{body: bidFor(q, "1000")}
		}}
		m := NewManager(t.Context(), config(f, b, &table{}))
		defer m.Close()
		req := steady("control.pause.at=1s", "control.pause.campaigns=3", "limits.pause_s_max=2")
		req.Scenario = "updates"
		began := time.Now()
		res := finish(t, m, req)
		got, err := m.BidsOf([]uint32{1})
		if err != nil {
			t.Fatal(err)
		}
		errored := res.Total.Errors + res.Warmup.Errors
		if errored == 0 || uint64(len(got.UnansweredSentUs)) != errored {
			t.Fatal(len(got.UnansweredSentUs), "kept of", errored)
		}
		for _, sent := range got.UnansweredSentUs {
			if at := time.UnixMicro(sent); at.Before(began) || sent > got.LastSentUs {
				t.Fatal(sent)
			}
		}
	})
}

// Other scenarios keep nothing.
func TestNoBidsWithoutAPause(t *testing.T) {
	f := files(t)
	synctest.Test(t, func(t *testing.T) {
		<-time.After(time.Until(time.Date(2026, 1, 5, 12, 0, 0, 0, time.UTC)))
		b := &bidder{start: time.Now(), do: func(q *asked, _ int, _ time.Duration) behaviour {
			return behaviour{body: bidFor(q, "1000")}
		}}
		cfg := config(f, b, &table{})
		cfg.Log = slog.New(slog.DiscardHandler)
		m := NewManager(t.Context(), cfg)
		defer m.Close()
		finish(t, m, steady())
		mux := http.NewServeMux()
		m.Routes(mux)
		for _, path := range []string{"/run/bids/top?n=1", "/run/bids?campaigns=1"} {
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			if w.Code != http.StatusConflict {
				t.Error(path, w.Code)
			}
		}
	})
}
