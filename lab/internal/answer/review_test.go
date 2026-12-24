package answer

import (
	"strings"
	"testing"
)

// An invalid answer keeps the bid that can be read, so that its row can be
// looked up by bid_id.
func TestInvalidAnswerKeepsItsBid(t *testing.T) {
	const id = "0193f2f0c1d27c3a8b4e5f6a7b8c9d0e"
	for name, tc := range map[string]struct {
		old, new string
		bid      *Bid
	}{
		"below the floor":  {`"price":42.7`, `"price":1`, &Bid{id, 345, 1000}},
		"another request":  {requestID, "x", &Bid{id, 345, 42700}},
		"currency":         {`"cur":"RUB"`, `"cur":"USD"`, &Bid{id, 345, 42700}},
		"size":             {`"w":300`, `"w":1`, &Bid{id, 345, 42700}},
		"unknown campaign": {`"cid":"345"`, `"cid":"5000"`, &Bid{id, 5000, 42700}},
		"not a UUIDv7":     {"c1d27c3a", "c1d24c3a", &Bid{"0193f2f0c1d24c3a8b4e5f6a7b8c9d0e", 345, 42700}},
		"id is no uuid":    {id, "abc", nil},
		"no price":         {`"price":42.7,`, ``, nil},
		"no campaign":      {`"cid":"345",`, ``, nil},
	} {
		b, reason := Check(200, []byte(strings.Replace(good, tc.old, tc.new, 1)), expect())
		if reason == OK || (b == nil) != (tc.bid == nil) || (b != nil && *b != *tc.bid) {
			t.Errorf("%s: %q %+v, want %+v", name, reason, b, tc.bid)
		}
	}
}

// A price has up to 4 decimal places (TZ 5 and 6.1).
func TestDecimalPlacesOfThePrice(t *testing.T) {
	for price, want := range map[string]Reason{
		"42.7004": OK, "42.70000000": OK, "4.27004e1": OK, "427004e-4": OK,
		"42.70001": BadPrice, "42.700000001": BadPrice, "4.270001e1": BadPrice,
	} {
		b, reason := Check(200, []byte(strings.Replace(good, `"price":42.7`, `"price":`+price, 1)), expect())
		if reason != want {
			t.Errorf("%s: %q, want %q", price, reason, want)
		}
		// Rounded to the nearest micro-unit, not up.
		if want == OK && (b == nil || b.PriceMicros != 42700) {
			t.Errorf("%s: %+v", price, b)
		}
	}
}
