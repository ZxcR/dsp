// Package auction is the auction of the exchange (TZ 7.2). Money is whole
// micro-units for one impression.
package auction

// Types of the auction, the values of "at" of OpenRTB.
const (
	FirstPrice  = 1
	SecondPrice = 2
)

// Result of one auction. ClearMicros is what the winner pays, 0 if it lost.
type Result struct {
	Won         bool
	ClearMicros int64
}

// Run holds the auction of our bid against the best other one. We win if the
// bid is above the other one and not below the floor; a tie is lost. The winner
// of a first price auction pays its bid, of a second price one the other bid
// (TZ 7.2: this one may be below the floor).
func Run(kind uint8, bid, competitor, floor int64) Result {
	if bid <= competitor || bid < floor {
		return Result{}
	}
	if kind == SecondPrice {
		return Result{Won: true, ClearMicros: competitor}
	}
	return Result{Won: true, ClearMicros: bid}
}
