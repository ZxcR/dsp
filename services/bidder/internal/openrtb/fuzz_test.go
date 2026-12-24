package openrtb

import (
	"encoding/json"
	"errors"
	"testing"

	"dsp-lab/platform/token"
)

func FuzzParseRequest(f *testing.F) {
	f.Add(example(f, "request-banner.json"))
	for _, seed := range []string{
		``, `null`, `{}`, `{"id":"r","imp":[null]}`,
		withImp(banner + `,"bidfloor":1e400`),
		withImp(banner + `,"bidfloor":"1","bidfloorcur":"USD"`),
		withImp(`"banner":{"format":[{"w":1,"h":1},{"w":4294967295,"h":0}]}`),
		`{"id":"r","cur":["RUB"],"at":2,"tmax":-1,"imp":[{"id":"1",` + banner + `}],"app":{"cat":["IAB1"]},` +
			`"regs":{"ext":{"gdpr":1}},"user":{"consent":"c","buyeruid":"` + uid + `"},"device":{"lmt":0}}`,
	} {
		f.Add([]byte(seed))
	}
	b := builder(f)
	f.Fuzz(func(t *testing.T, body []byte) {
		r, err := Parse(body, exchange, 4)
		if err != nil {
			if r != nil || !errors.Is(err, ErrBadRequest) {
				t.Fatalf("%v with %v", err, r)
			}
			return
		}
		if r.ID == "" || r.TMaxMS < 0 || (r.AuctionType != FirstPrice && r.AuctionType != SecondPrice) {
			t.Fatalf("request: %+v", r)
		}
		if n := len(r.Imps) + len(r.Skipped); n == 0 || n > 4 {
			t.Fatalf("%d impressions", n)
		}
		if r.Consent == (r.UserID == token.UserID{}) {
			t.Fatal("consent and user number disagree")
		}
		for _, s := range r.Skipped {
			if s.ImpID == "" || (s.Reason != UnsupportedImp && s.Reason != NoSize) {
				t.Fatalf("skipped: %+v", s)
			}
		}
		var bids []Bid
		for _, imp := range r.Imps {
			if imp.ID == "" || imp.FloorMicros < 0 || len(imp.Sizes) == 0 {
				t.Fatalf("impression: %+v", imp)
			}
			bids = append(bids, testBid(imp.ID, max(imp.FloorMicros, 1)))
		}
		if len(bids) == 0 {
			return
		}
		if out, err := b.Build(r, bids); err != nil || !json.Valid(out) {
			t.Fatalf("response: %v: %s", err, out)
		}
	})
}
