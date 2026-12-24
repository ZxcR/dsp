// Package lease is what the engine knows about the shares of the budget that a
// bidder holds (TZ 6.3, "Клиент долей в бидере"). The client that gets them from
// budgeter comes with stage 4; until then Stub gives everything.
package lease

import (
	"math"
	"time"
)

// FullPace is the pace, in millionths, of a campaign that always takes part.
const FullPace = 1_000_000

// Key names a share: a campaign and the budget day of its advertiser.
type Key struct {
	AdvertiserID uint32
	CampaignID   uint32
	Day          uint32 // yyyymmdd of business time
}

// State of a live share.
type State struct {
	AvailableMicros int64
	PacePPM         uint32 // chance to take part, in millionths
}

// Shares is safe for concurrent use and never blocks: it is called on the path
// of a bid request.
type Shares interface {
	// State returns the share of k at the technical time now. ok is false when
	// there is no live share of that day.
	State(k Key, now time.Time) (s State, ok bool)

	// Want marks that the campaign fits a request and has no share, or one that
	// is too small, so that it gets asked for. maxBidMicros is "one bid" of the
	// campaign (TZ 6.3): a smaller share never passes the filter of the engine,
	// so no share asked for may be below it, whatever the bids cost.
	Want(k Key, maxBidMicros int64)

	// Reserve takes the full price of a bid from the share of the day of k and
	// adds it to the open bids of the second now.UnixMilli() / 1000: the engine
	// stamps the bid with the same now, so this is the number of bid_ms. It is
	// atomic: it refuses when the share is over at the technical time now, is of
	// another day or has less than the price. The end of a share is compared by
	// the monotonic reading of now.
	Reserve(k Key, priceMicros int64, now time.Time) bool
}

// Stub gives every campaign a share without a limit.
type Stub struct{}

// State implements Shares.
func (Stub) State(Key, time.Time) (State, bool) {
	return State{AvailableMicros: math.MaxInt64, PacePPM: FullPace}, true
}

// Want implements Shares.
func (Stub) Want(Key, int64) {}

// Reserve implements Shares.
func (Stub) Reserve(_ Key, priceMicros int64, _ time.Time) bool { return priceMicros > 0 }
