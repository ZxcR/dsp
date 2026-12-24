package engine

import "math/bits"

const ppm = 1_000_000

// The bounds of the random factor of exploration, in millionths (TZ 6.1). The
// TZ gives them no key in the settings.
const (
	exploreLowPPM  = 700_000
	exploreHighPPM = 1_300_000
)

// scalePPM returns floor(micros * factor / 10^6) for non-negative micros,
// through 128 bits, and stops at the largest int64.
func scalePPM(micros int64, factor uint32) int64 {
	hi, lo := bits.Mul64(uint64(micros), uint64(factor))
	if hi >= ppm {
		return maxInt64
	}
	q, _ := bits.Div64(hi, lo, ppm)
	if q > uint64(maxInt64) {
		return maxInt64
	}
	return int64(q)
}

const maxInt64 = int64(^uint64(0) >> 1)

// finalPrice is the last step of every price: not above max_bid and the global
// cap, not below the floor of the impression, and positive. Nothing changes the
// price after it. ok is false when no price satisfies all of them.
func finalPrice(price, maxBid, globalMax, floor int64) (int64, bool) {
	low := max(floor, 1)
	high := min(maxBid, globalMax)
	if high < low {
		return 0, false
	}
	return min(max(price, low), high), true
}
