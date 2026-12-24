package market

import (
	"math"
	"sort"

	"dsp-lab/lab/internal/rng"
)

// uniform is in [0, 1).
func uniform(r *rng.R) float64 { return float64(r.Uint64()>>11) / (1 << 53) }

// normal is a draw of N(0, 1), by Box and Muller.
func normal(r *rng.R) float64 {
	u, v := 1-uniform(r), uniform(r) // u is in (0, 1]
	return math.Sqrt(-2*math.Log(u)) * math.Cos(2*math.Pi*v)
}

func lognormal(r *rng.R, median, sigma float64) float64 {
	return median * math.Exp(sigma*normal(r))
}

// cdf picks an index with the probability of its weight.
type cdf []float64

func newCDF(weights []float64) cdf {
	c := make(cdf, len(weights))
	sum := 0.0
	for i, w := range weights {
		sum += w
		c[i] = sum
	}
	for i := range c {
		c[i] /= sum
	}
	return c
}

func (c cdf) pick(u float64) int {
	return min(sort.Search(len(c), func(i int) bool { return c[i] > u }), len(c)-1)
}

// zipf weighs rank i, from 0, as 1 / (i+1)^s. s may be 1 and below, unlike in
// math/rand.
func zipf(n int, s float64) cdf {
	w := make([]float64, n)
	for i := range w {
		w[i] = math.Pow(float64(i+1), -s)
	}
	return newCDF(w)
}
