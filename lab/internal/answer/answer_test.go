package answer

import (
	"strings"
	"testing"
)

const (
	requestID = "0123456789abcdef0000000000000007"
	// A token of the length of TZ 6.4.
	token = "EAGT8vDB0nw6i05fanuMnQ4yhS0uEbQ3k1cQmXo8mC9d7Yl0c3dWn5qk0a9pLxT1sVbN2mJ6hG4fD8eR3wQ7yU5iO1pAsDfGhJkLzXcVbNm1234567"
	good  = `{"id":"` + requestID + `","cur":"RUB","seatbid":[{"bid":[{` +
		`"id":"0193f2f0c1d27c3a8b4e5f6a7b8c9d0e","impid":"1","price":42.7,` +
		`"nurl":"https://t.example/v1/win?p=${AUCTION_PRICE}&t=` + token + `",` +
		`"burl":"https://t.example/v1/bill?p=${AUCTION_PRICE}\u0026t=` + token + `",` +
		`"adm":"<a href=\"https://t.example/v1/click?t=` + token + `\"><img src=\"https://cdn.example/9.jpg\"></a>` +
		`<img src=\"https://t.example/v1/imp?t=` + token + `\">",` +
		`"adomain":["shop.example"],"cid":"345","crid":"3450","w":300,"h":250}]}]}`
)

func expect() *Expect {
	return &Expect{
		RequestID: requestID, ImpID: "1", Currency: "RUB", FloorMicros: 18500, Width: 300, Height: 250,
		BlockedAdv: []string{"blocked.example", "adv7.example"}, SendsBURL: true, Campaigns: 1000,
	}
}

func TestValidAnswers(t *testing.T) {
	b, reason := Check(200, []byte(good), expect())
	if reason != OK || *b != (Bid{ID: "0193f2f0c1d27c3a8b4e5f6a7b8c9d0e", CampaignID: 345, PriceMicros: 42700}) {
		t.Fatalf("%q %+v", reason, b)
	}
	if b, reason := Check(204, nil, expect()); b != nil || reason != OK {
		t.Error("204:", reason)
	}
	// Without burl for an exchange that sends none.
	want := expect()
	want.SendsBURL = false
	start := strings.Index(good, `"burl"`)
	noBURL := good[:start] + good[strings.Index(good, `"adm"`):]
	if _, reason := Check(200, []byte(noBURL), want); reason != OK {
		t.Error("without burl:", reason)
	}
	// Exactly the floor.
	want = expect()
	want.FloorMicros = 42700
	if _, reason := Check(200, []byte(good), want); reason != OK {
		t.Error("price at the floor:", reason)
	}
}

// Every violation on its own makes a good answer invalid.
func TestEveryViolation(t *testing.T) {
	type change struct{ old, new string }
	swap := func(old, repl string) []change { return []change{{old, repl}} }
	cases := []struct {
		name    string
		reason  Reason
		status  int
		body    []change
		request func(*Expect)
	}{
		{name: "500", reason: BadStatus, status: 500},
		{name: "400", reason: BadStatus, status: 400},
		{name: "broken JSON", reason: BadBody, body: swap(`]}]}`, `]}`)},
		{name: "no bids", reason: BadBody, body: swap(`"seatbid":[`, `"seatbid":[],"other":[`)},
		{name: "another request", reason: BadID, body: swap(requestID, strings.Repeat("0", 32))},
		{name: "bid id is not a UUIDv7", reason: BadBid, body: swap("0193f2f0c1d27c3a", "0193f2f0c1d24c3a")},
		{name: "bid id with dashes", reason: BadBid, body: swap("0193f2f0c1d27c3a", "0193f2f0-c1d2-7c3a-")},
		{name: "another impression", reason: BadImp, body: swap(`"impid":"1"`, `"impid":"2"`)},
		{name: "two bids for one impression", reason: BadImp, body: swap(`"bid":[{`, `"bid":[{"id":"x"},{`)},
		{name: "no campaign", reason: BadCampaign, body: swap(`"cid":"345",`, ``)},
		{name: "unknown campaign", reason: BadCampaign, body: swap(`"cid":"345"`, `"cid":"1001"`)},
		{name: "campaign 0", reason: BadCampaign, body: swap(`"cid":"345"`, `"cid":"0"`)},
		{name: "no creative", reason: BadCreative, body: swap(`"crid":"3450",`, ``)},
		{name: "currency", reason: BadCurrency, body: swap(`"cur":"RUB"`, `"cur":"USD"`)},
		{name: "no currency", reason: BadCurrency, body: swap(`"cur":"RUB",`, ``)},
		{name: "no price", reason: BadPrice, body: swap(`"price":42.7,`, ``)},
		{name: "price as a string", reason: BadPrice, body: swap(`"price":42.7`, `"price":"42.7"`)},
		{name: "price null", reason: BadPrice, body: swap(`"price":42.7`, `"price":null`)},
		{name: "price zero", reason: BadPrice, body: swap(`"price":42.7`, `"price":0`)},
		{name: "price negative", reason: BadPrice, body: swap(`"price":42.7`, `"price":-1`)},
		{name: "price huge", reason: BadPrice, body: swap(`"price":42.7`, `"price":1e30`)},
		{name: "below the floor", reason: BelowFloor, body: swap(`"price":42.7`, `"price":18.49`)},
		// It rounds to the floor in micro-units and is still below it.
		{name: "just below the floor", reason: BelowFloor, body: swap(`"price":42.7`, `"price":18.4999`)},
		{name: "width", reason: BadSize, body: swap(`"w":300`, `"w":301`)},
		{name: "height", reason: BadSize, body: swap(`"h":250`, `"h":90`)},
		{name: "no banner in the request", reason: BadSize, request: func(e *Expect) { e.Width, e.Height = 0, 0 }},
		{name: "no macro in nurl", reason: BadNURL, body: swap(`win?p=${AUCTION_PRICE}`, `win?p=1`)},
		{name: "no token in nurl", reason: BadNURL, body: swap(`win?p=${AUCTION_PRICE}&t=`, `win?p=${AUCTION_PRICE}&x=`)},
		{name: "no burl", reason: BadBURL, body: swap(`"burl":`, `"lurl":`)},
		{name: "no macro in burl", reason: BadBURL, body: swap(`bill?p=${AUCTION_PRICE}`, `bill?p=1`)},
		{name: "another token in burl", reason: BadBURL, body: swap(`\u0026t=`, `\u0026t=A`)},
		{name: "burl for an exchange without it", reason: ExtraBURL, request: func(e *Expect) { e.SendsBURL = false }},
		{name: "empty burl for an exchange without it", reason: ExtraBURL, body: swap(`"burl":"`, `"burl":"","x":"`),
			request: func(e *Expect) { e.SendsBURL = false }},
		{name: "no click link", reason: BadMarkup, body: swap(`/v1/click?t=`, `/v1/x?t=`)},
		{name: "no pixel", reason: BadMarkup, body: swap(`/v1/imp?t=`, `/v1/x?t=`)},
		{name: "another token in adm", reason: BadMarkup, body: swap(`/v1/imp?t=`, `/v1/imp?t=A`)},
		{name: "no adomain", reason: BadAdomain, body: swap(`"adomain":["shop.example"],`, ``)},
		{name: "empty adomain", reason: BadAdomain, body: swap(`["shop.example"]`, `[""]`)},
		{name: "blocked", reason: Blocked, body: swap(`["shop.example"]`, `["shop.example","ADV7.example"]`)},
	}
	seen := map[Reason]bool{}
	for _, tc := range cases {
		body := good
		for _, c := range tc.body {
			if !strings.Contains(body, c.old) {
				t.Fatalf("%s: %q is not in the answer", tc.name, c.old)
			}
			body = strings.Replace(body, c.old, c.new, 1)
		}
		want := expect()
		if tc.request != nil {
			tc.request(want)
		}
		status := tc.status
		if status == 0 {
			status = 200
		}
		if b, reason := Check(status, []byte(body), want); reason != tc.reason || b != nil {
			t.Errorf("%s: reason %q, want %q, bid %+v", tc.name, reason, tc.reason, b)
		}
		seen[tc.reason] = true
	}
	for _, reason := range Reasons {
		if !seen[reason] {
			t.Errorf("no case for %q", reason)
		}
	}
}

func TestRedact(t *testing.T) {
	const user = "9b1c0f6ae2f84d0e8e6b5a4c3d2e1f00"
	body := strings.Replace(good, `"cid"`, `"ext":{"u":"`+strings.ToUpper(user)+`","v":"exch-user-5"},"short":"?p=1&t=SHORT","esc":"a\u0026t=abc","cid"`, 1)
	got := Redact([]byte(body), user, "exch-user-5")
	for _, secret := range []string{token, token[:20], "SHORT", "t=abc", user, strings.ToUpper(user), "exch-user-5"} {
		if strings.Contains(got, secret) {
			t.Errorf("%q is left in %s", secret, got)
		}
	}
	if !strings.Contains(got, requestID) || !strings.Contains(got, `"price":42.7`) {
		t.Errorf("the example lost what it is kept for: %s", got)
	}
	if long := Redact([]byte(strings.Repeat("a b ", 4000))); len(long) != exampleBytes {
		t.Error("length", len(long))
	}
}
