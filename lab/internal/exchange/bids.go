package exchange

import (
	"cmp"
	"errors"
	"slices"
)

// The bids of each campaign are kept only in a run of a scenario that pauses
// campaigns (control.pause): the check of the pause is made of them. All moments
// are when the request was sent, microseconds of the clock of the computer.

// ErrNoBids: the run keeps no bids.
var ErrNoBids = errors.New("exchange: this run keeps no bids by campaign")

// BidAt is one bid of a campaign.
type BidAt struct {
	SentUs int64  `json:"sent_us"`
	ID     string `json:"bid_id"`
}

// CampaignBids are the bids of one campaign, the warm-up included.
type CampaignBids struct {
	Campaign uint32  `json:"campaign"`
	Bids     []BidAt `json:"bids"`
}

// Bids is what the exchange saw of some campaigns.
type Bids struct {
	RunID      string `json:"run_id"`
	LastSentUs int64  `json:"last_sent_us"` // of any request
	LastBidUs  int64  `json:"last_bid_us"`  // of any campaign
	// InvalidSentUs is when the last request with an invalid answer was sent.
	InvalidSentUs int64 `json:"invalid_sent_us"`
	// UnansweredSentUs is when each request without an answer was sent.
	UnansweredSentUs []int64        `json:"unanswered_sent_us,omitempty"`
	Campaigns        []CampaignBids `json:"campaigns"`
}

// Count is a campaign and how many bids it has.
type Count struct {
	Campaign uint32 `json:"campaign"`
	Bids     int    `json:"bids"`
}

type bidLog struct {
	lastSent, lastBid, invalid int64
	unanswered                 []int64
	byCampaign                 map[uint32][]BidAt
}

// note is told under r.mu about one request that is over. campaign 0: no bid;
// unanswered: the connection failed or the wait ended.
func (l *bidLog) note(sentUs int64, campaign uint32, bidID string, invalid, unanswered bool) {
	l.lastSent = max(l.lastSent, sentUs)
	if unanswered {
		l.unanswered = append(l.unanswered, sentUs)
	}
	if invalid {
		l.invalid = max(l.invalid, sentUs)
	}
	if campaign != 0 {
		l.lastBid = max(l.lastBid, sentUs)
		l.byCampaign[campaign] = append(l.byCampaign[campaign], BidAt{sentUs, bidID})
	}
}

// TopBids are the n campaigns with the most bids so far, the most first; of
// equal ones the lower number.
func (m *Manager) TopBids(n int) (string, []Count, error) {
	r, err := m.withBids()
	if err != nil {
		return "", nil, err
	}
	r.mu.Lock()
	out := make([]Count, 0, len(r.bids.byCampaign))
	for campaign, list := range r.bids.byCampaign {
		out = append(out, Count{campaign, len(list)})
	}
	r.mu.Unlock()
	slices.SortFunc(out, func(a, b Count) int {
		return cmp.Or(cmp.Compare(b.Bids, a.Bids), cmp.Compare(a.Campaign, b.Campaign))
	})
	return r.plan.RunID, out[:min(max(n, 0), len(out))], nil
}

// BidsOf are the bids of the campaigns.
func (m *Manager) BidsOf(campaigns []uint32) (Bids, error) {
	r, err := m.withBids()
	if err != nil {
		return Bids{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := Bids{
		RunID: r.plan.RunID, LastSentUs: r.bids.lastSent, LastBidUs: r.bids.lastBid, InvalidSentUs: r.bids.invalid,
		UnansweredSentUs: slices.Clone(r.bids.unanswered),
	}
	for _, c := range campaigns {
		// A copy: the run may still append.
		out.Campaigns = append(out.Campaigns, CampaignBids{c, slices.Clone(r.bids.byCampaign[c])})
	}
	return out, nil
}

func (m *Manager) withBids() (*run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case m.run == nil:
		return nil, ErrNoRun
	case m.run.bids == nil:
		return nil, ErrNoBids
	}
	return m.run, nil
}
