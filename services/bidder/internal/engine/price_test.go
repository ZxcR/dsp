package engine

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"
)

func TestScalePPMDoesNotOverflow(t *testing.T) {
	// micros * ppm leaves int64 above 9.2e12, that is 9.2 million roubles.
	check := func(micros int64, factor uint32) {
		want := new(big.Int).Mul(big.NewInt(micros), big.NewInt(int64(factor)))
		want.Quo(want, big.NewInt(ppm))
		if !want.IsInt64() {
			want.SetInt64(math.MaxInt64)
		}
		if got := scalePPM(micros, factor); got != want.Int64() {
			t.Errorf("scalePPM(%d, %d) = %d, want %d", micros, factor, got, want)
		}
	}
	for _, micros := range []int64{0, 1, 999_999, 9_223_372_036_854, 9_223_372_036_855, 1 << 50, math.MaxInt64 - 1, math.MaxInt64} {
		for _, factor := range []uint32{1, exploreLowPPM, ppm - 1, ppm, ppm + 1, exploreHighPPM, math.MaxUint32} {
			check(micros, factor)
		}
	}
	r := rand.New(rand.NewPCG(3, 4))
	for range 10_000 {
		check(r.Int64(), exploreLowPPM+r.Uint32N(exploreHighPPM-exploreLowPPM+1))
	}
}

func TestFinalPrice(t *testing.T) {
	for _, c := range []struct {
		price, maxBid, global, floor int64
		want                         int64
		ok                           bool
	}{
		{500, 1000, 2000, 0, 500, true},
		{5000, 1000, 2000, 0, 1000, true},
		{5000, 3000, 2000, 0, 2000, true},
		{10, 1000, 2000, 100, 100, true}, // exploration below the floor
		{0, 1000, 2000, 0, 1, true},      // a bid is positive
		{-7, 1000, 2000, 0, 1, true},
		{500, 100, 2000, 101, 0, false},
		{500, 1000, 99, 100, 0, false},
		{500, 0, 2000, 0, 0, false},
		{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64, true},
	} {
		if got, ok := finalPrice(c.price, c.maxBid, c.global, c.floor); got != c.want || ok != c.ok {
			t.Errorf("finalPrice(%d, %d, %d, %d) = %d, %v", c.price, c.maxBid, c.global, c.floor, got, ok)
		}
	}
}
