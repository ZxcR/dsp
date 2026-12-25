// Package two holds benchmarks that do nothing, for the tests of tools/bench.sh.
package two

import "testing"

func BenchmarkFirst(b *testing.B) {
	for b.Loop() {
	}
}

func BenchmarkSecond(b *testing.B) {
	for b.Loop() {
	}
}
