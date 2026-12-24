// Package auction is the auction of the exchange (TZ 7.2). Money is whole
// micro-units for one impression.
package auction

// Types of the auction, the values of "at" of OpenRTB.
const (
	FirstPrice  = 1
	SecondPrice = 2
)

// Outcomes of a request, the values of the column outcome of truth.auctions.
const (
	Timeout = "timeout"
	Nobid   = "nobid"
	Invalid = "invalid"
	Lost    = "lost"
	Won     = "won"
)

// Money are the amounts of one row of truth.auctions.
type Money struct {
	BidPriceMicros   int64
	CompetitorMicros int64 // the best other bid
	FloorMicros      int64
	ClearPriceMicros int64
}

// Answer is what came back for a request.
type Answer struct {
	Invalid, Late bool
	// Bid: the answer has a bid with a price, valid or not.
	Bid         bool
	PriceMicros int64
}

// Settle tells the outcome of a request and the money of its row. An invalid
// answer goes before a late one; neither takes part in the auction, but its bid
// is kept.
func Settle(kind uint8, a Answer, competitor, floor int64) (string, Money) {
	m := Money{CompetitorMicros: competitor, FloorMicros: floor}
	if a.Bid {
		m.BidPriceMicros = a.PriceMicros
	}
	switch {
	case a.Invalid:
		return Invalid, m
	case a.Late:
		return Timeout, m
	case !a.Bid:
		return Nobid, m
	}
	won := Run(kind, a.PriceMicros, competitor, floor)
	if !won.Won {
		return Lost, m
	}
	m.ClearPriceMicros = won.ClearMicros
	return Won, m
}

// Result of one auction. ClearMicros is what the winner pays, 0 if it lost.
type Result struct {
	Won         bool
	ClearMicros int64
}

// Run holds the auction of our bid against the best other one. We win if the
// bid is above the other one and not below the floor; a tie is lost. The winner
// of a first price auction pays its bid, of a second price one the larger of the
// other bid and the floor (owner's decision for TZ 7.2): never more than its
// own bid, which is not below the floor.
func Run(kind uint8, bid, competitor, floor int64) Result {
	if bid <= competitor || bid < floor {
		return Result{}
	}
	if kind == SecondPrice {
		return Result{Won: true, ClearMicros: max(competitor, floor)}
	}
	return Result{Won: true, ClearMicros: bid}
}
