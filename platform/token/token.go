// Package token seals and opens the event token carried by all links of a bid
// (version 1, AES-256-GCM, 114 characters of unpadded base64url). The format is
// checked byte for byte against reference/token_vectors.json.
//
// Age of a token and consent rules are checked by the callers.
package token

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
)

const (
	version = 1
	maxKeys = 16
	keyLen  = 32

	headerLen = 17 // version and key number, bid_id
	plainLen  = 52
	tagLen    = 16
	rawLen    = headerLen + plainLen + tagLen // 85
	textLen   = 114                           // rawLen in unpadded base64
)

// Errors of Open. They tell the reasons of a rejection apart and never quote the
// token.
var (
	ErrMalformed  = errors.New("token: malformed")
	ErrVersion    = errors.New("token: unknown version")
	ErrUnknownKey = errors.New("token: unknown key number")
	ErrAuth       = errors.New("token: authentication failed")
)

// ErrKeys is the error of ParseKeys. Its text never quotes the keys.
var ErrKeys = errors.New("token: invalid keys")

// Strict rejects a last character with non-zero unused bits, so that a token
// has one spelling only.
var encoding = base64.RawURLEncoding.Strict()

// Token is the content of an event token.
//
// Printing or encoding a Token hides UserID only; all other fields are shown.
// Even UserID is shown in one case, described at its type: never log as a whole
// a struct that keeps a Token in an unexported field.
type Token struct {
	BidID          [16]byte // UUIDv7
	BidMS          uint64   // technical time of the bid, ms
	BudgetDay      uint32   // yyyymmdd of the business time in the advertiser's zone
	ExchangeID     uint16
	Flags          uint16 // bit 0: exploration
	AdvertiserID   uint32
	CampaignID     uint32
	CreativeID     uint32
	BidPriceMicros int64
	UserID         UserID // zero without consent
}

// UserID is the number of a user; the bytes are read by slicing.
//
// Printing with fmt or slog and encoding to JSON give a placeholder when the
// value is printed directly or is reached through exported fields. fmt cannot
// call methods of a value reached through an unexported field, so for
// struct{ tok Token } the verbs %v, %+v, %#v and %x, and the slog text handler,
// print the bytes of the user number. Never log such a struct as a whole. A
// conversion to [16]byte is not hidden either.
type UserID [16]byte

const redacted = "[redacted]"

// String implements fmt.Stringer.
func (UserID) String() string { return redacted }

// Format implements fmt.Formatter, which covers %x, %#v and other verbs.
func (UserID) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue implements slog.LogValuer.
func (UserID) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalText implements encoding.TextMarshaler, used by JSON.
func (UserID) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// Keyring holds the token keys. The last key seals, every key opens.
type Keyring struct {
	// A pointer, so that printing a struct that holds a Keyring in an unexported
	// field, where fmt cannot call Format, shows an address and not the keys.
	keys *keys
}

type keys struct {
	byNumber [maxKeys]cipher.AEAD
	sealing  byte
}

// String implements fmt.Stringer.
func (Keyring) String() string { return redacted }

// Format implements fmt.Formatter.
func (Keyring) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue implements slog.LogValuer.
func (Keyring) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalText implements encoding.TextMarshaler.
func (Keyring) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// ParseKeys reads the value of DSP_TOKEN_KEYS: up to 16 pairs
// "number:64 hex digits" separated by commas, numbers 0..15 without repeats.
func ParseKeys(value string) (*Keyring, error) {
	if value == "" {
		return nil, fmt.Errorf("%w: no keys", ErrKeys)
	}
	if strings.Count(value, ",") >= maxKeys {
		return nil, fmt.Errorf("%w: more than %d keys", ErrKeys, maxKeys)
	}
	ring := &keys{}
	for i, pair := range strings.Split(value, ",") {
		// Errors name the position only: any part of a pair may be a key.
		fail := func(reason string) (*Keyring, error) {
			return nil, fmt.Errorf("%w: pair %d: %s", ErrKeys, i+1, reason)
		}
		number, digits, found := strings.Cut(pair, ":")
		if !found {
			return fail("expected number:key")
		}
		n, err := strconv.Atoi(number)
		if err != nil || n < 0 || n >= maxKeys || strconv.Itoa(n) != number {
			return fail("key number must be 0..15")
		}
		if ring.byNumber[n] != nil {
			return fail("repeated key number")
		}
		if len(digits) != 2*keyLen {
			return fail("key must be 64 hex digits")
		}
		key, err := hex.DecodeString(digits)
		if err != nil {
			return fail("key must be 64 hex digits")
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return fail("unusable key")
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return fail("unusable key")
		}
		ring.byNumber[n] = aead
		ring.sealing = byte(n)
	}
	return &Keyring{keys: ring}, nil
}

// Seal returns the token of t, encrypted with the last key.
//
// The nonce is taken from t.BidID. Sealing two different contents with the same
// bid_id under one key repeats the nonce, which reveals the difference of the
// plaintexts and lets tokens be forged: a new bid needs a new bid_id, and the
// content of a bid must not change once sealed.
func (k *Keyring) Seal(t Token) string {
	return k.seal(t, k.keys.sealing)
}

func (k *Keyring) seal(t Token, number byte) string {
	raw := make([]byte, headerLen, rawLen)
	raw[0] = version<<4 | number
	copy(raw[1:], t.BidID[:])

	le := binary.LittleEndian
	plain := make([]byte, 0, plainLen)
	plain = le.AppendUint64(plain, t.BidMS)
	plain = le.AppendUint32(plain, t.BudgetDay)
	plain = le.AppendUint16(plain, t.ExchangeID)
	plain = le.AppendUint16(plain, t.Flags)
	plain = le.AppendUint32(plain, t.AdvertiserID)
	plain = le.AppendUint32(plain, t.CampaignID)
	plain = le.AppendUint32(plain, t.CreativeID)
	plain = le.AppendUint64(plain, uint64(t.BidPriceMicros))
	plain = append(plain, t.UserID[:]...)

	raw = k.keys.byNumber[number].Seal(raw, nonce(raw), plain, raw[:headerLen])
	return encoding.EncodeToString(raw)
}

// nonce is bid_id[4:16].
func nonce(raw []byte) []byte { return raw[1+4 : headerLen] }

// Open checks a token and returns its content.
func (k *Keyring) Open(s string) (Token, error) {
	if len(s) != textLen {
		return Token{}, ErrMalformed
	}
	// The decoder skips \r and \n; the decoded length then comes out short.
	raw, err := encoding.DecodeString(s)
	if err != nil || len(raw) != rawLen {
		return Token{}, ErrMalformed
	}
	if raw[0]>>4 != version {
		return Token{}, ErrVersion
	}
	aead := k.keys.byNumber[raw[0]&0x0f]
	if aead == nil {
		return Token{}, ErrUnknownKey
	}
	plain, err := aead.Open(nil, nonce(raw), raw[headerLen:], raw[:headerLen])
	if err != nil {
		return Token{}, ErrAuth
	}

	le := binary.LittleEndian
	t := Token{
		BidMS:          le.Uint64(plain[0:]),
		BudgetDay:      le.Uint32(plain[8:]),
		ExchangeID:     le.Uint16(plain[12:]),
		Flags:          le.Uint16(plain[14:]),
		AdvertiserID:   le.Uint32(plain[16:]),
		CampaignID:     le.Uint32(plain[20:]),
		CreativeID:     le.Uint32(plain[24:]),
		BidPriceMicros: int64(le.Uint64(plain[28:])),
	}
	copy(t.BidID[:], raw[1:headerLen])
	copy(t.UserID[:], plain[36:])
	return t, nil
}
