package openrtb

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"dsp-lab/platform/money"
	"dsp-lab/platform/token"
)

const testKeys = "3:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

var now = time.UnixMilli(1_798_012_800_123)

func keys(t testing.TB) *token.Keyring {
	t.Helper()
	k, err := token.ParseKeys(testKeys)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func builder(t testing.TB) *Builder {
	t.Helper()
	b, err := NewBuilder(keys(t), "https://t.dsp.example", 60)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func testBid(imp string, price int64) Bid {
	bid := Bid{
		ImpID: imp,
		Token: token.Token{
			BudgetDay: 20261223, AdvertiserID: 12, CampaignID: 345, CreativeID: 9001, BidPriceMicros: price, Flags: 1,
		},
		ImageURL: "https://cdn.dsp.example/c/9001.jpg", ADomain: "shop.example", Width: 300, Height: 250,
	}
	Stamp(&bid.Token, now)
	return bid
}

func respond(t *testing.T, r *Request, bids ...Bid) wireResponse {
	t.Helper()
	body, err := builder(t).Build(r, bids)
	if err != nil {
		t.Fatal(err)
	}
	var res wireResponse
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	return res
}

var tokenInLink = regexp.MustCompile(`[?&]t=([A-Za-z0-9_-]{114})`)

func opened(t *testing.T, link string) token.Token {
	t.Helper()
	m := tokenInLink.FindStringSubmatch(link)
	if m == nil {
		t.Fatalf("no token in %s", link)
	}
	tok, err := keys(t).Open(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

var links = regexp.MustCompile(`https://t\.dsp\.example/v1/[a-z]+\?[^" ]+`)

// fields decodes JSON with the tokens and the number of the bid replaced.
func fields(t *testing.T, data []byte, number string) any {
	t.Helper()
	var v any
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	var walk func(any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			for k := range x {
				x[k] = walk(x[k])
			}
		case []any:
			for i := range x {
				x[i] = walk(x[i])
			}
		case string:
			x = tokenInLink.ReplaceAllStringFunc(x, func(s string) string { return s[:3] + "TOKEN" })
			return strings.ReplaceAll(x, number, "NUMBER")
		}
		return v
	}
	return walk(v)
}

func TestResponseExample(t *testing.T) {
	r, err := Parse(example(t, "request-banner.json"), exchange, 4)
	if err != nil {
		t.Fatal(err)
	}
	bid := testBid("1", 42700)
	body, err := builder(t).Build(r, []Bid{bid})
	if err != nil {
		t.Fatal(err)
	}
	got := fields(t, body, hex.EncodeToString(bid.Token.BidID[:]))
	want := fields(t, example(t, "response-bid.json"), "0193f2f0c1d27c3a8b4e5f6a7b8c9d0e")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}

	// All four links carry one token, and it says what the response says.
	out := respond(t, r, bid).SeatBid[0].Bid[0]
	found := append([]string{out.NURL, out.BURL}, links.FindAllString(out.ADM, -1)...)
	if len(found) != 4 {
		t.Fatalf("links: %v", found)
	}
	wantToken := bid.Token
	wantToken.ExchangeID, wantToken.UserID = 1, uidBytes
	for i, path := range []string{"/v1/win?", "/v1/bill?", "/v1/click?", "/v1/imp?"} {
		if !strings.Contains(found[i], path) {
			t.Errorf("link %d is %s", i, found[i])
		}
		tok := opened(t, found[i])
		if tok != wantToken {
			t.Errorf("link %d: token %+v", i, tok)
		}
		micros, err := money.MicrosFromAuctionPrice(out.Price.String())
		if err != nil || micros != tok.BidPriceMicros {
			t.Errorf("price %s, token %d", out.Price, tok.BidPriceMicros)
		}
		if out.ID != hex.EncodeToString(tok.BidID[:]) || tok.BidMS != uint64(now.UnixMilli()) ||
			out.CID != strconv.Itoa(int(tok.CampaignID)) || out.CrID != strconv.Itoa(int(tok.CreativeID)) {
			t.Errorf("numbers of %+v differ from %+v", out, tok)
		}
	}
}

// TZ 5: price = floor(micros / 1000 * 10^4) / 10^4, and it converts back.
func TestResponsePrice(t *testing.T) {
	r := parse(t, withImp(banner))
	r2 := rand.New(rand.NewPCG(1, 2))
	prices := []int64{1, 9, 999, 1000, 1001, 42700, 5_000_000, 1_000_000_000, math.MaxInt64}
	for range 500 {
		prices = append(prices, 1+r2.Int64N(1<<r2.IntN(62)+1))
	}
	for _, micros := range prices {
		price := respond(t, r, testBid("1", micros)).SeatBid[0].Bid[0].Price.String()
		// micros/1000 has at most three places, so floor to four is exact.
		want := strconv.FormatInt(micros/1000, 10)
		if rest := micros % 1000; rest != 0 {
			want += strings.TrimRight(fmt.Sprintf(".%03d", rest), "0")
		}
		back, err := money.MicrosFromAuctionPrice(price)
		if price != want || err != nil || back != micros {
			t.Fatalf("%d: price %s, want %s, back %d, %v", micros, price, want, back, err)
		}
	}
}

func TestResponseSeats(t *testing.T) {
	r := parse(t, withImp(banner))
	a, b, c := testBid("1", 1000), testBid("2", 2000), testBid("3", 3000)
	b.Token.AdvertiserID = 99
	res := respond(t, r, a, b, c)
	if len(res.SeatBid) != 2 || res.SeatBid[0].Seat != "12" || res.SeatBid[1].Seat != "99" ||
		len(res.SeatBid[0].Bid) != 2 || res.SeatBid[0].Bid[1].ImpID != "3" || res.SeatBid[1].Bid[0].ImpID != "2" {
		t.Errorf("%+v", res.SeatBid)
	}
	if res.BidID != res.SeatBid[0].Bid[0].ID || res.ID != "r" || res.Cur != "RUB" {
		t.Errorf("bidid %s, id %s, cur %s", res.BidID, res.ID, res.Cur)
	}
	// Every bid has its own token.
	if opened(t, res.SeatBid[0].Bid[0].NURL) == opened(t, res.SeatBid[0].Bid[1].NURL) {
		t.Error("one token for two bids")
	}
	// The caller's bids are not changed.
	if a.Token.ExchangeID != 0 {
		t.Error("the bid of the caller was changed")
	}
}

// The token names the exchange of the request, and an exchange without "burl"
// still gets the pixel of the show.
func TestResponseOfAnotherExchange(t *testing.T) {
	second := Exchange{Number: 2, Currency: "RUB", DefaultAuctionType: FirstPrice}
	r, err := Parse([]byte(withImp(banner)), second, 4)
	if err != nil {
		t.Fatal(err)
	}
	bid := testBid("1", 1000)
	bid.Token.ExchangeID = 1 // overwritten
	out := respond(t, r, bid).SeatBid[0].Bid[0]
	if out.BURL != "" {
		t.Errorf("burl: %s", out.BURL)
	}
	found := append([]string{out.NURL}, links.FindAllString(out.ADM, -1)...)
	if len(found) != 3 || !strings.Contains(found[2], "/v1/imp?") {
		t.Fatalf("links: %v", found)
	}
	for _, link := range found {
		if got := opened(t, link).ExchangeID; got != 2 {
			t.Errorf("exchange %d in %s", got, link)
		}
	}
}

func TestResponseOptionalFields(t *testing.T) {
	r := parse(t, withImp(banner))
	r.Exchange.SendsBurl = false
	bid := testBid("1", 1000)
	body, err := builder(t).Build(r, []Bid{bid})
	if err != nil {
		t.Fatal(err)
	}
	for _, absent := range []string{"burl", "/v1/bill", "erid", `"ext"`} {
		if bytes.Contains(body, []byte(absent)) {
			t.Errorf("%q in %s", absent, body)
		}
	}
	bid.ERID = "2VtzqxAbc"
	body, err = builder(t).Build(r, []Bid{bid})
	if err != nil || !bytes.Contains(body, []byte(`"ext":{"nroa":{"erid":"2VtzqxAbc"}}`)) {
		t.Errorf("%v: %s", err, body)
	}
}

func TestResponseHostileCreative(t *testing.T) {
	hostile := `x"></a><script>'${AUCTION_PRICE}` + "\n\\\u2028&"
	r := parse(t, `{"id":"r\"</a>","imp":[{"id":"\"}]",`+banner+`}]}`)
	bid := testBid(r.Imps[0].ID, 1000)
	bid.ImageURL, bid.ADomain, bid.ERID = hostile, hostile, hostile
	res := respond(t, r, bid) // decodes: the JSON is whole
	out := res.SeatBid[0].Bid[0]
	if res.ID != `r"</a>` || out.ImpID != `"}]` || out.ADomain[0] != hostile || out.Ext.NROA.ERID != hostile {
		t.Errorf("data changed: %+v", out)
	}
	// The markup has the same tags and attributes as with a harmless address.
	shape := regexp.MustCompile(`^<a href="[^"<>]*" target="_blank"><img src="[^"<>']*" width="300" height="250"></a>` +
		`<img src="[^"<>]*" width="1" height="1">$`)
	if !shape.MatchString(out.ADM) {
		t.Errorf("markup: %s", out.ADM)
	}
	if strings.Contains(out.ADM, "<script") || strings.Contains(out.ADM, "${") {
		t.Errorf("not escaped: %s", out.ADM)
	}
	// The macro stays literal where the exchange must replace it.
	for _, link := range []string{out.NURL, out.BURL} {
		u, err := url.Parse(link)
		if err != nil || u.Query().Get("p") != "${AUCTION_PRICE}" {
			t.Errorf("%v: %s", err, link)
		}
	}
}

func TestBuildRefusesMistakes(t *testing.T) {
	r := parse(t, withImp(banner))
	good := testBid("1", 1000)
	unstamped, otherTime, free, negative := good, good, good, good
	noDay, noAdvertiser, noCampaign, noCreative := good, good, good, good
	noDay.Token.BudgetDay = 0
	noAdvertiser.Token.AdvertiserID = 0
	noCampaign.Token.CampaignID = 0
	noCreative.Token.CreativeID = 0
	unstamped.Token.BidID = [16]byte{}
	otherTime.Token.BidMS++
	free.Token.BidPriceMicros = 0
	negative.Token.BidPriceMicros = -1
	for name, bids := range map[string][]Bid{
		"no bids": nil, "no number": {unstamped}, "time differs": {otherTime}, "free": {free},
		"negative": {negative}, "number twice": {good, good},
		"no budget day": {noDay}, "no advertiser": {noAdvertiser}, "no campaign": {noCampaign},
		"no creative": {noCreative}, "one bad of two": {testBid("1", 1000), noCampaign},
	} {
		if body, err := builder(t).Build(r, bids); err == nil || body != nil {
			t.Errorf("%s: accepted: %s", name, body)
		}
	}
}

func TestNewBuilder(t *testing.T) {
	for _, bad := range []string{"", "t.dsp.example", "/v1", "ftp://x", "https://", `https://x/"><`,
		"https://x?a=1", "https://x#f", "https://x/$"} {
		if _, err := NewBuilder(keys(t), bad, 60); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if _, err := NewBuilder(nil, "https://x", 60); err == nil {
		t.Error("accepted no keys")
	}
	if _, err := NewBuilder(keys(t), "https://x", 0); err == nil {
		t.Error("accepted exp 0")
	}
	b, err := NewBuilder(keys(t), "http://tracker:8080/e/", 60)
	if err != nil {
		t.Fatal(err)
	}
	body, err := b.Build(parse(t, withImp(banner)), []Bid{testBid("1", 1)})
	if err != nil || !bytes.Contains(body, []byte("http://tracker:8080/e/v1/win?")) {
		t.Errorf("%v: %s", err, body)
	}
}

// I9: printing and logging the structs of the package.
func TestPrintingHidesUserAndToken(t *testing.T) {
	r := parse(t, `{"id":"r","imp":[{"id":"1",`+banner+`}],"user":{"buyeruid":"`+uid+`"}}`)
	bid := testBid("1", 42700)
	bid.Token.UserID = uidBytes
	b := builder(t)
	body, err := b.Build(r, []Bid{bid})
	if err != nil {
		t.Fatal(err)
	}
	sealed := tokenInLink.FindSubmatch(body)[1]

	var out bytes.Buffer
	for _, v := range []any{r, *r, bid, &bid, []Bid{bid}, b, *b, r.Imps, r.Skipped} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%d"} {
			fmt.Fprintf(&out, verb+"\n", v)
		}
		slog.New(slog.NewTextHandler(&out, nil)).Info("x", "v", v)
		slog.New(slog.NewJSONHandler(&out, nil)).Info("x", "v", v)
	}
	number := hex.EncodeToString(bid.Token.BidID[:])
	for name, secret := range map[string]string{
		"user number in hex":        uid,
		"user number in hex, upper": strings.ToUpper(uid),
		"user number as %v":         strings.Trim(fmt.Sprint([16]byte(uidBytes)), "[]"),
		"user number as %#v":        "0x9b, 0x1c, 0xf",
		"token":                     string(sealed),
		"number of the bid":         number,
		"bytes of the bid":          strings.Trim(fmt.Sprint(bid.Token.BidID), "[]"),
		"token key":                 "000102030405",
	} {
		if strings.Contains(out.String(), secret) {
			t.Errorf("printed: %s", name)
		}
	}
}

func BenchmarkParse(b *testing.B) {
	body := example(b, "request-banner.json")
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Parse(body, exchange, 4); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBuild(b *testing.B) {
	r, err := Parse(example(b, "request-banner.json"), exchange, 4)
	if err != nil {
		b.Fatal(err)
	}
	builder, bids := builder(b), []Bid{testBid("1", 42700)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := builder.Build(r, bids); err != nil {
			b.Fatal(err)
		}
	}
}
