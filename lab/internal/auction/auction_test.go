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
		{"second price, other below the floor", SecondPrice, 30000, 5000, 20000, Result{true, 20000}},
		{"second price, other at the floor", SecondPrice, 30000, 20000, 20000, Result{true, 20000}},
		{"second price, other above the floor", SecondPrice, 30000, 25000, 20000, Result{true, 25000}},
		{"second price, no floor", SecondPrice, 30000, 5000, 0, Result{true, 5000}},
		{"second price, bid at the floor", SecondPrice, 20000, 5000, 20000, Result{true, 20000}},
		{"first price, other below the floor", FirstPrice, 30000, 5000, 20000, Result{true, 30000}},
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

func TestSettle(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answer  Answer
		outcome string
		price   int64
		clear   int64
	}{
		{"won", Answer{Bid: true, PriceMicros: 30}, Won, 30, 20},
		{"lost", Answer{Bid: true, PriceMicros: 20}, Lost, 20, 0},
		{"no bid", Answer{PriceMicros: 30}, Nobid, 0, 0},
		{"late", Answer{Late: true, Bid: true, PriceMicros: 30}, Timeout, 30, 0},
		{"invalid before late", Answer{Invalid: true, Late: true, Bid: true, PriceMicros: 30}, Invalid, 30, 0},
		{"invalid without a bid", Answer{Invalid: true}, Invalid, 0, 0},
	} {
		outcome, money := Settle(SecondPrice, tc.answer, 20, 10)
		if want := (Money{tc.price, 20, 10, tc.clear}); outcome != tc.outcome || money != want {
			t.Errorf("%s: %s %+v", tc.name, outcome, money)
		}
	}
}
