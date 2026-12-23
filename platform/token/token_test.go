package token

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
)

type vectors struct {
	KeyHex string `json:"key_hex"`
	Valid  []struct {
		KeyID  int    `json:"key_id"`
		Token  string `json:"token"`
		Fields struct {
			BidID          string `json:"bid_id"`
			BidMS          uint64 `json:"bid_ms"`
			BudgetDay      uint32 `json:"budget_day"`
			ExchangeID     uint16 `json:"exchange_id"`
			Flags          uint16 `json:"flags"`
			AdvertiserID   uint32 `json:"advertiser_id"`
			CampaignID     uint32 `json:"campaign_id"`
			CreativeID     uint32 `json:"creative_id"`
			BidPriceMicros int64  `json:"bid_price_micros"`
			UserID         string `json:"user_id"`
		} `json:"fields"`
	} `json:"valid"`
	Invalid []struct {
		Why   string `json:"why"`
		Token string `json:"token"`
	} `json:"invalid"`
}

func load(tb testing.TB) vectors {
	tb.Helper()
	data, err := os.ReadFile("../../reference/token_vectors.json")
	if err != nil {
		tb.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(data, &v); err != nil {
		tb.Fatal(err)
	}
	if len(v.Valid) == 0 || len(v.Invalid) == 0 {
		tb.Fatal("no vectors")
	}
	return v
}

func ring(tb testing.TB, value string) *Keyring {
	tb.Helper()
	k, err := ParseKeys(value)
	if err != nil {
		tb.Fatal(err)
	}
	return k
}

func id16(tb testing.TB, s string) (out [16]byte) {
	tb.Helper()
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 16 {
		tb.Fatalf("bad id %q", s)
	}
	copy(out[:], b)
	return out
}

func vectorToken(tb testing.TB, v vectors, i int) Token {
	tb.Helper()
	f := v.Valid[i].Fields
	return Token{
		BidID: id16(tb, f.BidID), BidMS: f.BidMS, BudgetDay: f.BudgetDay, ExchangeID: f.ExchangeID,
		Flags: f.Flags, AdvertiserID: f.AdvertiserID, CampaignID: f.CampaignID, CreativeID: f.CreativeID,
		BidPriceMicros: f.BidPriceMicros, UserID: id16(tb, f.UserID),
	}
}

var (
	keyA = strings.Repeat("a1", 32)
	keyB = strings.Repeat("b2", 32)
	keyC = strings.Repeat("c3", 32)
)

func sample() Token {
	return Token{
		BidID: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, BidMS: math.MaxUint64,
		BudgetDay: 20261223, ExchangeID: 3, Flags: 0xfffe, AdvertiserID: 4, CampaignID: 5, CreativeID: 6,
		BidPriceMicros: math.MinInt64, UserID: UserID{0xde, 0xad, 0xbe, 0xef, 15: 0x7f},
	}
}

func TestValidVectors(t *testing.T) {
	v := load(t)
	for i, valid := range v.Valid {
		k := ring(t, strconv.Itoa(valid.KeyID)+":"+v.KeyHex)
		want := vectorToken(t, v, i)
		if got := k.Seal(want); got != valid.Token {
			t.Errorf("vector %d: sealed %s", i, got)
		}
		got, err := k.Open(valid.Token)
		if err != nil || got != want {
			t.Errorf("vector %d: opened %v, %v", i, got, err)
		}
		if [16]byte(got.UserID) != [16]byte(want.UserID) {
			t.Errorf("vector %d: wrong user id", i)
		}
	}
}

func TestInvalidVectors(t *testing.T) {
	v := load(t)
	// Every key number the vectors use, so that they fail for their own reason.
	k := ring(t, "0:"+v.KeyHex+",5:"+v.KeyHex)
	want := map[string]error{
		"изменён один бит шифртекста": ErrAuth,
		"подменён bid_id":             ErrAuth,
		"неизвестная версия":          ErrVersion,
		"обрезан":                     ErrMalformed,
	}
	for _, invalid := range v.Invalid {
		got, err := k.Open(invalid.Token)
		if err == nil || got != (Token{}) {
			t.Errorf("%s: accepted", invalid.Why)
		}
		if w, ok := want[invalid.Why]; !ok || !errors.Is(err, w) {
			t.Errorf("%s: %v, want %v", invalid.Why, err, w)
		}
	}
}

func TestAnyChangedByteIsRejected(t *testing.T) {
	k := ring(t, "0:"+keyA+",1:"+keyA) // the same key twice: the number is authenticated too
	good := k.Seal(sample())
	raw, err := encoding.DecodeString(good)
	if err != nil || len(raw) != 85 {
		t.Fatalf("length %d, %v", len(raw), err)
	}
	for i := range raw {
		for bit := range 8 {
			bad := bytes.Clone(raw)
			bad[i] ^= 1 << bit
			if got, err := k.Open(encoding.EncodeToString(bad)); err == nil || got != (Token{}) {
				t.Errorf("byte %d bit %d: accepted", i, bit)
			}
		}
	}
}

func TestStrictEncoding(t *testing.T) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	k := ring(t, "0:"+keyA)
	good := k.Seal(sample())
	if len(good) != 114 {
		t.Fatalf("length %d", len(good))
	}

	bad := map[string]string{
		"empty": "", "short": good[:113], "long": good + "A", "padded": good + "==", "very long": strings.Repeat("A", 1<<20),
		"newline added":    good[:50] + "\n" + good[50:],
		"newlines added":   good + "\r\n",
		"newline replaces": good[:50] + "\n" + good[51:],
		"cr replaces last": good[:113] + "\r",
		"standard base64":  "+" + good[1:],
		"space":            good[:113] + " ",
		"non ascii":        good[:112] + "я",
	}
	// The last of 114 characters carries 2 bits of data and 4 unused bits.
	last := strings.IndexByte(alphabet, good[113])
	for extra := 1; extra < 16; extra++ {
		bad["unused bits "+strconv.Itoa(extra)] = good[:113] + string(alphabet[last|extra])
	}
	for name, s := range bad {
		if _, err := k.Open(s); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestKeyRotation(t *testing.T) {
	old := ring(t, "3:"+keyA)
	oldToken := old.Seal(sample())

	// The last listed key seals, whatever its number.
	rotated := ring(t, "3:"+keyA+",9:"+keyC+",1:"+keyB)
	if got, err := rotated.Open(oldToken); err != nil || got != sample() {
		t.Errorf("old token: %v", err)
	}
	newToken := rotated.Seal(sample())
	if got, err := ring(t, "1:"+keyB).Open(newToken); err != nil || got != sample() {
		t.Errorf("new token is not sealed with the last key: %v", err)
	}
	if _, err := old.Open(newToken); !errors.Is(err, ErrUnknownKey) {
		t.Errorf("unknown key number: %v", err)
	}
	// The key is chosen by number, the other keys are not tried.
	if _, err := ring(t, "3:"+keyB+",4:"+keyA).Open(oldToken); !errors.Is(err, ErrAuth) {
		t.Errorf("wrong key under the number: %v", err)
	}
}

func TestSixteenKeys(t *testing.T) {
	pairs := make([]string, 16)
	for i := range pairs {
		pairs[i] = fmt.Sprintf("%d:%064x", i, i+1)
	}
	all := ring(t, strings.Join(pairs, ","))
	for i, pair := range pairs {
		s := ring(t, pair).Seal(sample())
		if got, err := all.Open(s); err != nil || got != sample() {
			t.Errorf("key %d: %v", i, err)
		}
	}
	// Upper case hex is the same key.
	s := ring(t, "0:"+keyA).Seal(sample())
	if _, err := ring(t, "0:"+strings.ToUpper(keyA)).Open(s); err != nil {
		t.Error(err)
	}
}

func TestBadKeys(t *testing.T) {
	// Every case holds recognisable key material that must not be quoted.
	key := strings.Repeat("9f", 32)
	pairs := make([]string, 17)
	for i := range pairs {
		pairs[i] = strconv.Itoa(i%16) + ":" + key
	}
	for name, value := range map[string]string{
		"empty":            "",
		"only comma":       ",",
		"no number":        key,
		"empty number":     ":" + key,
		"trailing comma":   "0:" + key + ",",
		"repeated number":  "1:" + key + ",1:" + keyA,
		"number 16":        "16:" + key,
		"negative number":  "-1:" + key,
		"signed number":    "+1:" + key,
		"padded number":    "01:" + key,
		"spaced number":    " 1:" + key,
		"not a number":     "x:" + key,
		"swapped":          key + ":1",
		"short key":        "0:" + key[:62],
		"long key":         "0:" + key + "9f",
		"odd length":       "0:" + key[:63],
		"not hex":          "0:" + key[:63] + "z",
		"space after key":  "0:" + key + " ",
		"newline after":    "0:" + key + "\n",
		"second is broken": "0:" + key + ",1:" + key[:10],
		"seventeen":        strings.Join(pairs, ","),
	} {
		k, err := ParseKeys(value)
		if !errors.Is(err, ErrKeys) || k != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for _, leak := range []string{"9f9f", "9F9F", "'z'", "U+007A", keyA[:6]} {
			if strings.Contains(err.Error(), leak) {
				t.Errorf("%s: error quotes the value: %v", name, err)
			}
		}
	}
}

func TestOpenErrorsDoNotQuoteTheToken(t *testing.T) {
	k := ring(t, "0:"+keyA)
	good := k.Seal(sample())
	for _, s := range []string{good[:113], "I" + good[1:], "EB" + good[2:], good[:60] + "!" + good[61:]} {
		_, err := k.Open(s)
		if err == nil {
			t.Fatalf("accepted %s", s)
		}
		if strings.Contains(err.Error(), good[20:30]) || strings.Contains(strings.ToLower(err.Error()), "deadbeef") {
			t.Errorf("error quotes the token: %v", err)
		}
	}
}

func TestNegativePriceRoundTrip(t *testing.T) {
	k := ring(t, "0:"+keyA)
	want := sample()
	want.BidPriceMicros = -1
	got, err := k.Open(k.Seal(want))
	if err != nil || got != want {
		t.Errorf("price %d, %v", got.BidPriceMicros, err)
	}
}

// printed returns v in every form a program might log or encode it.
func printed(t *testing.T, v any) string {
	t.Helper()
	var out bytes.Buffer
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%X", "%d", "%q"} {
		fmt.Fprintf(&out, verb+"\n", v)
	}
	slog.New(slog.NewTextHandler(&out, nil)).Info("m", "v", v)
	slog.New(slog.NewJSONHandler(&out, nil)).Info("m", "v", v)
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	out.Write(data)
	return out.String()
}

func TestUserIDIsNotPrinted(t *testing.T) {
	tok := sample()
	for _, v := range []any{tok, &tok, tok.UserID, &tok.UserID, []Token{tok}, struct{ T Token }{tok}} {
		out := strings.ToLower(printed(t, v))
		// Hex, decimal list and Go syntax of the first bytes of the user id.
		for _, leak := range []string{"deadbeef", "222 173", "222,173", "0xde", "3q2+7w"} {
			if strings.Contains(out, leak) {
				t.Errorf("%T: user id printed as %q in %s", v, leak, out)
			}
		}
		if !strings.Contains(out, redacted) {
			t.Errorf("%T: no placeholder", v)
		}
	}
}

func TestKeysAreNotPrinted(t *testing.T) {
	k := ring(t, "0:"+strings.Repeat("9f", 32))
	for _, v := range []any{k, *k} {
		out := printed(t, v)
		if !strings.Contains(out, redacted) || strings.Contains(out, "cipher") || strings.Contains(out, "gcm") {
			t.Errorf("%T printed as %s", v, out)
		}
	}
	// fmt cannot call methods of unexported fields; it must show only an address.
	type holder struct{ ring Keyring }
	type holderPtr struct{ ring *Keyring }
	for _, v := range []any{holder{*k}, &holder{*k}, holderPtr{k}} {
		out := printed(t, v)
		if strings.Contains(out, "cipher") || strings.Contains(out, "gcm") || strings.Contains(out, "159 159") || strings.Contains(out, "0x9f, 0x9f") {
			t.Errorf("%T printed as %s", v, out)
		}
	}
}

func FuzzOpenToken(f *testing.F) {
	v := load(f)
	k := ring(f, "0:"+v.KeyHex+",5:"+v.KeyHex)
	for _, valid := range v.Valid {
		f.Add(valid.Token)
	}
	for _, invalid := range v.Invalid {
		f.Add(invalid.Token)
	}
	f.Fuzz(func(t *testing.T, s string) {
		tok, err := k.Open(s)
		if err != nil {
			if tok != (Token{}) {
				t.Fatal("content returned with an error")
			}
			return
		}
		raw, err := encoding.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		// Sealing with the same key gives the same token.
		if got := k.seal(tok, raw[0]&0x0f); got != s {
			t.Fatalf("opened %q, sealed back as %q", s, got)
		}
	})
}
