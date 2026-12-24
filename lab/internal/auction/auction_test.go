package auction

import "testing"

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		kind                   uint8
		bid, competitor, floor int64
		want                   Result
	}{
		{"first price", FirstPrice, 30000, 20000, 10000, Result{true, 30000}},
		{"second price", SecondPrice, 30000, 20000, 10000, Result{true, 20000}},
		{"second price, other below the floor", SecondPrice, 30000, 5000, 10000, Result{true, 5000}},
		{"equal bids, first", FirstPrice, 20000, 20000, 10000, Result{}},
		{"equal bids, second", SecondPrice, 20000, 20000, 10000, Result{}},
		{"one micro above", FirstPrice, 20001, 20000, 10000, Result{true, 20001}},
		{"lower", SecondPrice, 19999, 20000, 10000, Result{}},
		{"at the floor", FirstPrice, 10000, 9999, 10000, Result{true, 10000}},
		{"below the floor", FirstPrice, 9999, 100, 10000, Result{}},
		{"no floor", FirstPrice, 1, 0, 0, Result{true, 1}},
		{"large", SecondPrice, 1<<62 + 1, 1 << 62, 0, Result{true, 1 << 62}},
	} {
		if got := Run(tc.kind, tc.bid, tc.competitor, tc.floor); got != tc.want {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
}
