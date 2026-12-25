// Package two holds benchmarks that do nothing, for the tests of tools/bench.sh.
package two

import (
	"os"
	"testing"
)

func init() {
	if os.Getenv("BENCH_TEST_BROKEN") != "" {
		panic("the tests do not start")
	}
}

func BenchmarkFirst(b *testing.B) {
	for b.Loop() {
	}
}

func BenchmarkSecond(b *testing.B) {
	for b.Loop() {
	}
}
