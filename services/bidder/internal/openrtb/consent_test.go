package openrtb

import (
	"fmt"
	"testing"
	"time"

	"dsp-lab/platform/token"
)

// bidFor answers the first impression and returns the user number in the token.
func bidFor(t *testing.T, r *Request) token.UserID {
	t.Helper()
	bid := testBid("1", 42700)
	bid.Token.UserID = uidBytes // a wrong engine: the request decides
	return opened(t, respond(t, r, bid).SeatBid[0].Bid[0].NURL).UserID
}

func checkConsent(t *testing.T, body string, want bool) {
	t.Helper()
	r := parse(t, body)
	id := token.UserID{}
	if want {
		id = uidBytes
	}
	if r.Consent != want || r.UserID != id {
		t.Errorf("%s: consent %v, want %v", body, r.Consent, want)
	}
	if got := bidFor(t, r); got != id {
		t.Errorf("%s: wrong user number in the token", body)
	}
}

// I8: every combination of the flags of TZ 5.
func TestConsentCombinations(t *testing.T) {
	flag := []string{"", "0", "1"}
	consents := []string{"", `""`, `"CPc7"`}
	buyers := []string{"", `""`, `"` + uid + `"`, `"` + uid[1:] + `"`, `"` + uid + `0"`, `"g` + uid[1:] + `"`,
		`"00000000000000000000000000000000"`}
	member := func(name, value string) string {
		if value == "" {
			return `"x":0`
		}
		return `"` + name + `":` + value
	}
	n := 0
	for _, coppa := range flag {
		for _, gdpr := range flag {
			for _, extGDPR := range flag {
				for _, consent := range consents {
					for _, lmt := range flag {
						for _, dnt := range flag {
							for bi, buyer := range buyers {
								body := fmt.Sprintf(`{"id":"r","imp":[{"id":"1",%s}],"regs":{%s,%s,"ext":{%s}},`+
									`"user":{%s,%s},"device":{%s,%s}}`, banner,
									member("coppa", coppa), member("gdpr", gdpr), member("gdpr", extGDPR),
									member("consent", consent), member("buyeruid", buyer),
									member("lmt", lmt), member("dnt", dnt))
								denied := coppa == "1" ||
									((gdpr == "1" || extGDPR == "1") && consent != `"CPc7"`) ||
									lmt == "1" || dnt == "1" || bi != 2
								checkConsent(t, body, !denied)
								n++
								if t.Failed() {
									return
								}
							}
						}
					}
				}
			}
		}
	}
	if n != 3*3*3*3*3*3*7 {
		t.Fatalf("%d cases", n)
	}
}

// A flag that cannot be read in full never gives consent.
func TestConsentUnreadableFlags(t *testing.T) {
	user := `"user":{"buyeruid":"` + uid + `"}`
	head := `{"id":"r","imp":[{"id":"1",` + banner + `}],` + user + `,`
	checkConsent(t, head+`"x":0}`, true)
	checkConsent(t, `{"id":"r","imp":[{"id":"1",`+banner+`}],"user":{"buyeruid":"9B1C0F6AE2F84D0E8E6B5A4C3D2E1F00"}}`, true)
	checkConsent(t, `{"id":"r","imp":[{"id":"1",`+banner+`}]}`, false)
	for _, value := range []string{`1`, `2`, `-1`, `0.0`, `"0"`, `"1"`, `true`, `false`, `null`, `[]`, `{}`} {
		for _, place := range []string{
			`"regs":{"coppa":%s}`, `"device":{"lmt":%s}`, `"device":{"dnt":%s}`,
		} {
			checkConsent(t, head+fmt.Sprintf(place, value)+`}`, false)
		}
		checkConsent(t, head+fmt.Sprintf(`"regs":{"gdpr":%s}`, value)+`}`, false)
		checkConsent(t, head+fmt.Sprintf(`"regs":{"ext":{"gdpr":%s}}`, value)+`}`, false)
	}
	// Repeated keys and another case of letters do not clear a flag.
	for _, members := range []string{
		`"regs":{"coppa":1,"coppa":0}`, `"regs":{"coppa":1,"COPPA":0}`, `"regs":{"coppa":1},"regs":{"coppa":0}`,
		`"regs":{"coppa":1},"regs":null`, `"device":{"lmt":1},"device":{}`, `"regs":{"ext":{"gdpr":1}},"regs":{"ext":null}`,
	} {
		checkConsent(t, head+members+`}`, false)
	}
}

func TestStamp(t *testing.T) {
	now := time.UnixMilli(1_798_012_800_123)
	var a, b token.Token
	Stamp(&a, now)
	Stamp(&b, now)
	if a.BidID == b.BidID {
		t.Error("two bids got one number")
	}
	for _, tok := range []token.Token{a, b} {
		var ms uint64
		for _, c := range tok.BidID[:6] {
			ms = ms<<8 | uint64(c)
		}
		if ms != uint64(now.UnixMilli()) || tok.BidMS != ms || tok.BidID[6]>>4 != 7 || tok.BidID[8]>>6 != 2 {
			t.Errorf("number %x, bid_ms %d", tok.BidID, tok.BidMS)
		}
	}
}

// Every bit after the time, but the version and the variant, is random: each of
// them differs between numbers of one millisecond.
func TestStampRandomBits(t *testing.T) {
	now := time.UnixMilli(1_798_012_800_123)
	var first token.Token
	Stamp(&first, now)
	var changed [16]byte
	// A random bit stays the same all this time once in 2^199.
	for range 199 {
		var next token.Token
		Stamp(&next, now)
		for i := range changed {
			changed[i] |= first.BidID[i] ^ next.BidID[i]
		}
	}
	want := [16]byte{6: 0x0f, 7: 0xff, 8: 0x3f, 9: 0xff, 10: 0xff, 11: 0xff, 12: 0xff, 13: 0xff, 14: 0xff, 15: 0xff}
	if changed != want {
		t.Errorf("bits that change: %x, want %x", changed, want)
	}
}
