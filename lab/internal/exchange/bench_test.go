package exchange

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"dsp-lab/lab/internal/schedule"
	"dsp-lab/lab/internal/truth"
)

// instant answers every request with a bid and costs as little as it can: it
// puts the id of the request into a ready answer.
type instant struct{ head, middle, tail []byte }

func (b instant) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	id := body[bytes.IndexByte(body, ':')+2:][:32]
	out := make([]byte, 0, len(b.head)+len(b.middle)+len(b.tail)+32)
	out = append(append(append(append(out, b.head...), id...), b.middle...), b.tail...)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(out))}, nil
}

// One request with everything the exchange does for it: the body from the pool,
// the check of an answer with a bid, the auction and the row written to a store
// in memory. The network and net/http are not here.
func BenchmarkRequest(b *testing.B) {
	bidder := instant{
		head:   []byte(`{"id":"`),
		middle: []byte(`","cur":"RUB","seatbid":[{"bid":[{"id":"0193f2f0c1d27c3a8b4e5f6a7b8c9d0e",`),
		tail: []byte(`"impid":"1","price":500,` +
			`"nurl":"https://t.example/v1/win?p=${AUCTION_PRICE}&t=` + fakeToken + `",` +
			`"burl":"https://t.example/v1/bill?p=${AUCTION_PRICE}&t=` + fakeToken + `",` +
			`"adm":"<a href=\"https://t.example/v1/click?t=` + fakeToken + `\"></a><img src=\"https://t.example/v1/imp?t=` +
			fakeToken + `\">","adomain":["shop.example"],"cid":"12","crid":"120","w":300,"h":250}]}]}`),
	}
	store := &table{}
	cfg := &Config{
		Files: files(b), Store: store, Log: slog.New(slog.DiscardHandler), Now: time.Now, Target: "http://bidder:8080",
		Metrics: NewMetrics(), PoolSize: 500,
	}
	// Every request a 300x250 banner; the first exchange takes burl, the second
	// does not, so only the first is asked.
	p, err := cfg.check(steady("market.sizes={300x250: 1}", "market.unsuitable_share=0"))
	if err != nil {
		b.Fatal(err)
	}
	p.settings.Exchanges = p.settings.Exchanges[:1]
	r := &run{cfg: cfg, plan: p}
	if err := r.prepare(b.Context()); err != nil {
		b.Fatal(err)
	}
	r.transport = bidder
	r.writer = truth.NewWriter(store, p.RunID, truth.DefaultLimits, cfg.Log)
	r.requests = b.Context()
	r.start = time.Now()
	r.sched, err = schedule.New(p.settings.Scenario, p.settings.Traffic.DayCurve, r.start, 1)
	if err != nil {
		b.Fatal(err)
	}
	seg := r.addSegment(r.sched.SegmentAt(3 * time.Second))

	seq := uint64(0)
	b.ReportAllocs()
	for b.Loop() {
		j := job{seq: seq, at: time.Since(r.start), seg: seg}
		r.schedule(j, 1)
		r.sends.Add(1)
		r.one(j)
		seq++
		if seq%100_000 == 0 {
			b.StopTimer()
			store.mu.Lock()
			clear(store.rows) // the memory of the rows is not of the exchange
			store.mu.Unlock()
			b.StartTimer()
		}
	}
	b.StopTimer()
	r.writer.Close(b.Context())
	if r.total.Won+r.total.Lost != seq {
		b.Fatalf("not every answer was a valid bid: %+v %+v", r.total.Counts, r.examples)
	}
}
