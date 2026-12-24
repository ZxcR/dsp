package targeting

import "math/bits"

// Set is a set of campaign numbers, bit n of the slice for number n.
type Set []uint64

// Has reports whether n is in the set.
func (s Set) Has(n int) bool { return n >= 0 && n/64 < len(s) && s[n/64]&(1<<(n%64)) != 0 }

// Next returns the smallest number of the set that is not below from, or -1:
//
//	for n := s.Next(0); n >= 0; n = s.Next(n + 1)
func (s Set) Next(from int) int {
	from = max(from, 0)
	for i := from / 64; i < len(s); i++ {
		w := s[i]
		if i == from/64 {
			w &= ^uint64(0) << (from % 64)
		}
		if w != 0 {
			return i*64 + bits.TrailingZeros64(w)
		}
	}
	return -1
}

// Count returns the number of campaigns in the set.
func (s Set) Count() int {
	n := 0
	for _, w := range s {
		n += bits.OnesCount64(w)
	}
	return n
}

func (s Set) add(n int)    { s[n/64] |= 1 << (n % 64) }
func (s Set) remove(n int) { s[n/64] &^= 1 << (n % 64) }

// or and and need other to be at least as long as s.
func (s Set) or(other Set) {
	for i := range s {
		s[i] |= other[i]
	}
}

func (s Set) and(other Set) {
	for i := range s {
		s[i] &= other[i]
	}
}
