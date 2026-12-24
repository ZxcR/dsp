// Package rng is the random source of the laboratory: a SplitMix64 stream
// picked by the seed and by what is being drawn. A draw depends only on those,
// not on the order of the calls, so one seed gives one traffic.
package rng

// R is one stream. It is a value: making one allocates nothing.
type R struct{ state uint64 }

// New returns the stream of the label and the keys, for example the seed and
// the number of a request.
func New(label string, keys ...uint64) R {
	h := uint64(0xcbf29ce484222325) // FNV-1a
	for i := range len(label) {
		h = (h ^ uint64(label[i])) * 0x100000001b3
	}
	for _, k := range keys {
		h = mix(h+0x9e3779b97f4a7c15) ^ k
	}
	return R{state: mix(h)}
}

// Uint64 returns the next number of the stream.
func (r *R) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	return mix(r.state)
}

// IntN returns a number in [0, n). n must be positive.
func (r *R) IntN(n int) int {
	return int(r.Uint64() % uint64(n))
}

// Percent is true in p cases out of a hundred.
func (r *R) Percent(p int) bool { return r.IntN(100) < p }

// Between returns a number in [lo, hi].
func (r *R) Between(lo, hi int) int { return lo + r.IntN(hi-lo+1) }

func mix(x uint64) uint64 {
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
