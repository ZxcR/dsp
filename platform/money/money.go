// Package money converts between OpenRTB prices and internal amounts.
//
// Inside the system money is an int64 number of micro-units for one impression;
// an OpenRTB price is a decimal number of units for one thousand impressions
// (CPM). Prices are read and written as decimal text and computed in integers,
// so no step goes through a binary fraction.
package money

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

// Errors of the conversions. Their texts never quote the input, which may come
// from an untrusted link.
var (
	// ErrSyntax means the input is not a number in the JSON grammar.
	ErrSyntax = errors.New("money: not a decimal number")
	// ErrNegative means the value is below zero.
	ErrNegative = errors.New("money: negative value")
	// ErrRange means the result does not fit into int64.
	ErrRange = errors.New("money: value out of range")
)

// perThousandShift turns a CPM price into micro-units for one impression:
// cpm * 1 000 000 / 1000 = cpm * 10^3.
const perThousandShift = 3

// MicrosFromBidFloor returns ceil(cpm * 1000) for imp[].bidfloor. cpm is the
// raw text of the JSON number.
func MicrosFromBidFloor(cpm string) (int64, error) {
	v, _, inexact, err := scale(cpm)
	if err != nil || !inexact {
		return v, err
	}
	return increment(v)
}

// MicrosFromAuctionPrice returns round(cpm * 1000), halves up, for the value of
// ${AUCTION_PRICE}.
func MicrosFromAuctionPrice(cpm string) (int64, error) {
	v, half, _, err := scale(cpm)
	if err != nil || !half {
		return v, err
	}
	return increment(v)
}

// CPMFromMicros returns floor(micros / 1000 * 10^4) / 10^4 as the text of a
// JSON number, for the price of a bid. micros / 1000 never has more than three
// decimal places, so the floor to four places drops nothing.
func CPMFromMicros(micros int64) (string, error) {
	if micros < 0 {
		return "", ErrNegative
	}
	out := strconv.FormatInt(micros/1000, 10)
	if rest := micros % 1000; rest != 0 {
		digits := strconv.FormatInt(1000+rest, 10)[1:] // keeps leading zeros
		out += "." + strings.TrimRight(digits, "0")
	}
	return out, nil
}

func increment(v int64) (int64, error) {
	if v == math.MaxInt64 {
		return 0, ErrRange
	}
	return v + 1, nil
}

// scale returns the integer part of s * 10^3. half reports that the dropped
// fraction is at least one half, inexact that it is not zero.
//
// It works on substrings of s: time is linear in len(s), no memory is
// allocated, and the size of the exponent does not matter.
func scale(s string) (whole int64, half, inexact bool, err error) {
	d, ok := parse(s)
	if !ok {
		return 0, false, false, ErrSyntax
	}
	if strings.Trim(d.integer, "0") == "" && strings.Trim(d.fraction, "0") == "" {
		return 0, false, false, nil // "-0" and "0e999999999" are plain zero
	}
	if d.negative {
		return 0, false, false, ErrNegative
	}

	// point is the number of digits left of the decimal point of the result.
	point := int64(len(d.integer)) + d.exponent + perThousandShift
	count := int64(len(d.integer) + len(d.fraction))

	// The value is not zero, so this loop overflows at most 19 digits after the
	// last digit of s however large point is.
	for i := int64(0); i < point; i++ {
		digit := int64(d.digit(i))
		if whole > (math.MaxInt64-digit)/10 {
			return 0, false, false, ErrRange
		}
		whole = whole*10 + digit
	}
	// With a negative point the first dropped digit is one of the zeros before
	// the digits of s.
	half = point >= 0 && d.digit(point) >= 5
	for i := max(point, 0); i < count && !inexact; i++ {
		inexact = d.digit(i) != 0
	}
	return whole, half, inexact, nil
}

type decimal struct {
	negative          bool
	integer, fraction string
	exponent          int64
}

// digit returns digit i of integer followed by fraction, and zero past the end.
func (d decimal) digit(i int64) byte {
	switch n := int64(len(d.integer)); {
	case i < n:
		return d.integer[i] - '0'
	case i-n < int64(len(d.fraction)):
		return d.fraction[i-n] - '0'
	default:
		return 0
	}
}

// exponentCap stops the exponent from overflowing. It is far above the length
// of any string, so a capped exponent gives the same result.
const exponentCap = 1 << 50

// parse splits a number written by the grammar of JSON (RFC 8259, section 6).
func parse(s string) (d decimal, ok bool) {
	s, d.negative = strings.CutPrefix(s, "-")

	d.integer, s = leadingDigits(s)
	if d.integer == "" || (len(d.integer) > 1 && d.integer[0] == '0') {
		return d, false
	}
	if rest, found := strings.CutPrefix(s, "."); found {
		if d.fraction, s = leadingDigits(rest); d.fraction == "" {
			return d, false
		}
	}
	if s == "" {
		return d, true
	}
	if s[0] != 'e' && s[0] != 'E' {
		return d, false
	}
	s = s[1:]
	sign := int64(1)
	if s != "" && (s[0] == '+' || s[0] == '-') {
		if s[0] == '-' {
			sign = -1
		}
		s = s[1:]
	}
	digits, rest := leadingDigits(s)
	if digits == "" || rest != "" {
		return d, false
	}
	for i := range len(digits) {
		if d.exponent < exponentCap {
			d.exponent = d.exponent*10 + int64(digits[i]-'0')
		}
	}
	d.exponent *= sign
	return d, true
}

func leadingDigits(s string) (digits, rest string) {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return s[:i], s[i:]
}
