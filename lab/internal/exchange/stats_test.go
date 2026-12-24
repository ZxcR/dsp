package exchange

import (
	"slices"
	"testing"

	"dsp-lab/lab/internal/rng"
)

// The percentile of the histogram is that of the sorted values within 1/128.
func TestPercentile(t *testing.T) {
	var h hist
	r := rng.New(rng.Request, 9)
	values := make([]int64, 20_000)
	for i := range values {
		values[i] = int64(r.IntN(5_000_000) >> r.IntN(16))
		h.add(values[i])
	}
	slices.Sort(values)
	for _, p := range []uint64{1, 500, 900, 990, 999, 1000} {
		want := values[(uint64(len(values))*p+999)/1000-1]
		got := h.percentile(p, 0)
		if got < want || got > want+want/128 {
			t.Errorf("p%d: %d, want %d", p, got, want)
		}
	}
	for i := range 5000 {
		if upperOf(bucketOf(int64(i))) < int64(i) || bucketOf(upperOf(i)) != i {
			t.Fatal("bucket", i)
		}
	}
	// 100 values and one more that is not known yet: it is above all of them.
	var few hist
	for range 99 {
		few.add(10)
	}
	if few.percentile(990, 1) != 10 || few.percentile(990, 2) != -1 {
		t.Error(few.percentile(990, 1), few.percentile(990, 2))
	}
}
