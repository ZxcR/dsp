package openrtb

import (
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"dsp-lab/platform/token"
)

var exchange = Exchange{Number: 1, Currency: "RUB", DefaultAuctionType: FirstPrice, SendsBurl: true}

const uid = "9b1c0f6ae2f84d0e8e6b5a4c3d2e1f00"

var uidBytes = token.UserID{0x9b, 0x1c, 0x0f, 0x6a, 0xe2, 0xf8, 0x4d, 0x0e, 0x8e, 0x6b, 0x5a, 0x4c, 0x3d, 0x2e, 0x1f, 0x00}

func example(t testing.TB, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("../../../../api/openrtb/examples/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func parse(t *testing.T, body string) *Request {
	t.Helper()
	r, err := Parse([]byte(body), exchange, 4)
	if err != nil {
		t.Fatalf("%s: %v", body, err)
	}
	return r
}

// withImp is a request with one impression made of the given members.
func withImp(members string) string {
	return `{"id":"r","imp":[{"id":"1",` + members + `}]}`
}

const banner = `"banner":{"w":300,"h":250}`

func TestParseExample(t *testing.T) {
	r, err := Parse(example(t, "request-banner.json"), exchange, 4)
	if err != nil {
		t.Fatal(err)
	}
	want := &Request{
		ID: "5f0c1a7be3d24c1c9a5a0f3d2b7e6a11", Exchange: exchange, TMaxMS: 100, AuctionType: FirstPrice,
		Imps:   []Imp{{ID: "1", Sizes: []Size{{300, 250}, {336, 280}}, FloorMicros: 18500, Pos: 1}},
		Domain: "news.example", PublisherID: "p77", Categories: []string{"IAB12"},
		Country: "RUS", Region: "MOW", DeviceType: 2, OS: "Windows", Language: "ru",
		BlockedCategories: []string{"IAB25", "IAB26"}, BlockedDomains: []string{"blocked.example"},
		UserID: uidBytes, Consent: true,
	}
	if !reflect.DeepEqual(r, want) {
		t.Errorf("got  %+v\nwant %+v", *r, *want)
	}
}

func TestParseBadRequest(t *testing.T) {
	for name, body := range map[string]string{
		"empty":             ``,
		"not JSON":          `id=1`,
		"cut":               `{"id":"r","imp":[{"id":"1"`,
		"trailing data":     `{"id":"r","imp":[{"id":"1"}]}x`,
		"null":              `null`,
		"array":             `[]`,
		"no id":             `{"imp":[{"id":"1"}]}`,
		"empty id":          `{"id":"","imp":[{"id":"1"}]}`,
		"number as id":      `{"id":5,"imp":[{"id":"1"}]}`,
		"no imp":            `{"id":"r"}`,
		"empty imp":         `{"id":"r","imp":[]}`,
		"imp not array":     `{"id":"r","imp":{}}`,
		"null imp":          `{"id":"r","imp":[null]}`,
		"imp not object":    `{"id":"r","imp":[7]}`,
		"no imp.id":         `{"id":"r","imp":[{"banner":{"w":1,"h":1}}]}`,
		"no id past limit":  `{"id":"r","imp":[{"id":"1"},{"id":"2"},{"id":"3"},{"id":"4"},{}]}`,
		"number as imp.id":  `{"id":"r","imp":[{"id":1}]}`,
		"bcat not list":     `{"id":"r","imp":[{"id":"1"}],"bcat":"IAB1"}`,
		"regs not object":   `{"id":"r","imp":[{"id":"1"}],"regs":1}`,
		"consent number":    `{"id":"r","imp":[{"id":"1"}],"user":{"consent":1}}`,
		"buyeruid number":   `{"id":"r","imp":[{"id":"1"}],"user":{"buyeruid":1234567}}`,
		"tmax string":       `{"id":"r","imp":[{"id":"1"}],"tmax":"100"}`,
		"tmax out of range": `{"id":"r","imp":[{"id":"1"}],"tmax":1e400}`,
	} {
		r, err := Parse([]byte(body), exchange, 4)
		if !errors.Is(err, ErrBadRequest) || r != nil {
			t.Errorf("%s: %v, %v", name, r, err)
		}
		if err != nil && strings.Contains(err.Error(), "1234567") {
			t.Errorf("%s: the error quotes the request: %v", name, err)
		}
	}
}

// Decision 003 and the other faults of an impression: the others stay.
func TestParseImpressions(t *testing.T) {
	for name, c := range map[string]struct {
		members string
		floor   int64
		reason  Reason
	}{
		"no floor":           {banner, 0, ""},
		"null floor":         {banner + `,"bidfloor":null`, 0, ""},
		"zero floor":         {banner + `,"bidfloor":0`, 0, ""},
		"minus zero":         {banner + `,"bidfloor":-0.0`, 0, ""},
		"floor rounds up":    {banner + `,"bidfloor":18.5000001`, 18501, ""},
		"tiny floor":         {banner + `,"bidfloor":1e-400`, 1, ""},
		"largest floor":      {banner + `,"bidfloor":9223372036854775.807`, 9223372036854775807, ""},
		"negative":           {banner + `,"bidfloor":-1`, 0, UnsupportedImp},
		"tiny negative":      {banner + `,"bidfloor":-1e-9`, 0, UnsupportedImp},
		"overflow":           {banner + `,"bidfloor":9223372036854775.808`, 0, UnsupportedImp},
		"1e400":              {banner + `,"bidfloor":1e400`, 0, UnsupportedImp},
		"string floor":       {banner + `,"bidfloor":"18.5"`, 0, UnsupportedImp},
		"object floor":       {banner + `,"bidfloor":{}`, 0, UnsupportedImp},
		"own currency":       {banner + `,"bidfloorcur":"RUB"`, 0, ""},
		"foreign currency":   {banner + `,"bidfloorcur":"USD"`, 0, UnsupportedImp},
		"no banner":          {`"video":{}`, 0, UnsupportedImp},
		"null banner":        {`"banner":null`, 0, UnsupportedImp},
		"string width":       {`"banner":{"w":"300","h":250}`, 0, UnsupportedImp},
		"negative width":     {`"banner":{"w":-300,"h":250}`, 0, UnsupportedImp},
		"no size":            {`"banner":{}`, 0, NoSize},
		"width only":         {`"banner":{"w":300,"format":[{"h":250}]}`, 0, NoSize},
		"format only":        {`"banner":{"format":[{"w":300,"h":250}]}`, 0, ""},
		"unknown fields too": {banner + `,"pmp":{"x":[1]},"ext":null`, 0, ""},
	} {
		body := `{"id":"r","zzz":{"a":1},"imp":[{"id":"bad",` + c.members + `},{"id":"good",` + banner + `}]}`
		r := parse(t, body)
		good := Imp{ID: "good", Sizes: []Size{{300, 250}}}
		if c.reason == "" {
			bad := Imp{ID: "bad", Sizes: []Size{{300, 250}}, FloorMicros: c.floor}
			if !reflect.DeepEqual(r.Imps, []Imp{bad, good}) || r.Skipped != nil {
				t.Errorf("%s: %+v, skipped %v", name, r.Imps, r.Skipped)
			}
		} else if !reflect.DeepEqual(r.Imps, []Imp{good}) || !slices.Equal(r.Skipped, []Skipped{{"bad", c.reason}}) {
			t.Errorf("%s: %+v, skipped %v", name, r.Imps, r.Skipped)
		}
	}
}

func TestParseSizesWithoutRepeats(t *testing.T) {
	r := parse(t, withImp(`"banner":{"w":336,"h":280,"format":[{"w":300,"h":250},{"w":336,"h":280},{"w":300,"h":250}]}`))
	if want := []Size{{300, 250}, {336, 280}}; !slices.Equal(r.Imps[0].Sizes, want) {
		t.Errorf("%v", r.Imps[0].Sizes)
	}
}

func TestParseMaxImps(t *testing.T) {
	imp := `{"id":"1",` + banner + `}`
	body := []byte(`{"id":"r","imp":[{"id":"0"},` + strings.Repeat(imp+",", 4) + imp + `]}`)
	r, err := Parse(body, exchange, 3)
	if err != nil || len(r.Imps) != 2 || len(r.Skipped) != 1 {
		t.Errorf("%v: %+v", err, r)
	}
}

func TestParseCurrencyOfRequest(t *testing.T) {
	foreign := parse(t, `{"id":"r","cur":["USD"],"imp":[{"id":"1",`+banner+`}]}`)
	if len(foreign.Imps) != 0 || !slices.Equal(foreign.Skipped, []Skipped{{"1", UnsupportedImp}}) {
		t.Errorf("%+v", foreign)
	}
	for _, cur := range []string{`[]`, `null`, `["USD","RUB"]`} {
		if r := parse(t, `{"id":"r","cur":`+cur+`,"imp":[{"id":"1",`+banner+`}]}`); len(r.Imps) != 1 {
			t.Errorf("cur %s: %+v", cur, r)
		}
	}
}

func TestParseDefaults(t *testing.T) {
	second := Exchange{Number: 7, Currency: "RUB", DefaultAuctionType: SecondPrice}
	for members, want := range map[string]struct {
		tmax int64
		at   uint8
	}{
		``:                  {0, SecondPrice},
		`,"tmax":0,"at":0`:  {0, SecondPrice},
		`,"tmax":-5`:        {0, SecondPrice},
		`,"tmax":80,"at":1`: {80, FirstPrice},
		`,"at":2`:           {0, SecondPrice},
		`,"at":257`:         {0, SecondPrice}, // 1 in a byte
		`,"tmax":null`:      {0, SecondPrice},
	} {
		r, err := Parse([]byte(`{"id":"r","imp":[{"id":"1"}]`+members+`}`), second, 4)
		if err != nil || r.TMaxMS != want.tmax || r.AuctionType != want.at || r.Exchange != second {
			t.Errorf("%s: %v: %+v", members, err, r)
		}
	}
}

func TestParseSiteOrApp(t *testing.T) {
	app := `"app":{"domain":"a.example","cat":["IAB1"],"publisher":{"id":"pa"}}`
	r := parse(t, `{"id":"r","imp":[{"id":"1"}],`+app+`}`)
	if r.Domain != "a.example" || r.PublisherID != "pa" || !slices.Equal(r.Categories, []string{"IAB1"}) {
		t.Errorf("app: %+v", r)
	}
	r = parse(t, `{"id":"r","imp":[{"id":"1"}],`+app+`,"site":{"domain":"s.example"}}`)
	if r.Domain != "s.example" || r.PublisherID != "" {
		t.Errorf("site goes first: %+v", r)
	}
}

// The two lists lose the order of the impressions; the reason of a request
// without bids is that of the last one (TZ 6.1).
func TestLastSkipped(t *testing.T) {
	const good, bad = `{"id":"g","banner":{"w":1,"h":1}}`, `{"id":"b"}`
	for imps, want := range map[string]bool{
		good: false, bad: true, bad + "," + good: false, good + "," + bad: true,
		// Impressions past max_imps are not looked at.
		good + "," + good + "," + bad: false,
	} {
		r, err := Parse([]byte(`{"id":"r","imp":[`+imps+`]}`), Exchange{Number: 1, Currency: "RUB"}, 2)
		if err != nil || r.LastSkipped != want {
			t.Errorf("%s: %v, %v", imps, r, err)
		}
	}
}
