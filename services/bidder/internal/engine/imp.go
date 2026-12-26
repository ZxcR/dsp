package engine

import (
	"cmp"
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/token"
	"dsp-lab/services/bidder/internal/lease"
	"dsp-lab/services/bidder/internal/model"
	"dsp-lab/services/bidder/internal/openrtb"
	"dsp-lab/services/bidder/internal/pricing"
	"dsp-lab/services/bidder/internal/profile"
	"dsp-lab/services/bidder/internal/targeting"
)

// The filters in the order of TZ 6.1, step 6. The reason of an impression is of
// the furthest filter that some candidate reached.
const (
	failedActive = iota
	failedBudget
	failedPace
	failedFloor
	failedPolicy
	failedFreq
	passed
)

var reasonOfFilter = [...]Reason{NoCandidates, FilteredBudget, FilteredPace, FilteredFloor, FilteredPolicy, FilteredFreq}

// imp finds a bid for one impression: steps 5 to 9.
func (e *Engine) imp(ctx context.Context, q *request, imp *openrtb.Imp) Reason {
	lap := e.o.Now()
	took := func(stage *time.Duration) {
		now := e.o.Now()
		*stage += now.Sub(lap)
		lap = now
	}

	index := q.cat.index
	words := index.Words()
	q.set, q.work = slices.Grow(q.set[:0], words), slices.Grow(q.work[:0], words)
	set := index.Match(q.set, q.work, &targeting.Request{
		Exchange:   uint32(q.in.Exchange.Number),
		Sizes:      q.targetSizes(imp),
		Region:     q.in.Region,
		DeviceType: q.in.DeviceType,
		OS:         q.in.OS,
		Language:   q.in.Language,
		Categories: q.in.Categories,
		Time:       q.business,
		Segments:   q.profile.Segments,
	})
	found := set.Count()
	q.res.Candidates.Index += found
	if found == 0 {
		took(&q.res.Stages.Index)
		return NoCandidates
	}
	index.FilterDomains(set, q.in.Domain)
	found = set.Count()
	q.res.Candidates.Domains += found
	took(&q.res.Stages.Index)
	if found == 0 {
		return BlockedDomain
	}

	// Step 6. Above max_candidates a random sample of those that passed stays.
	q.passed = q.passed[:0]
	furthest, seen := failedActive, 0
	for n := set.Next(0); n >= 0; n = set.Next(n + 1) {
		if slices.Contains(q.won, int32(n)) { // one impression for a campaign
			continue
		}
		c, stage := e.filter(q, imp, n)
		if stage != passed {
			furthest = max(furthest, stage)
			continue
		}
		if seen++; len(q.passed) < e.o.MaxCandidates {
			q.passed = append(q.passed, c)
		} else if i := rand.IntN(seen); i < len(q.passed) {
			q.passed[i] = c
		}
	}
	q.res.Candidates.Filtered += seen
	q.res.Candidates.Kept += len(q.passed)
	took(&q.res.Stages.Filter)
	if len(q.passed) == 0 {
		return reasonOfFilter[furthest]
	}

	// Step 7: the light estimate and the best top_k.
	q.input = model.Input{Request: q.in, Imp: imp, Segments: q.profile.Segments, Time: q.business}
	q.scored = q.scored[:0]
	for _, c := range q.passed {
		campaign := q.candidate(c)
		est := e.o.Model.Light(&q.input)
		value, ok := pricing.Value(campaign.GetGoal(), campaign.GetGoalPriceMicros(), est)
		if !ok {
			value = 0
		}
		q.scored = append(q.scored, scored{candidate: c, light: min(value, e.capOf(campaign)), estimate: est})
	}
	slices.SortFunc(q.scored, func(a, b scored) int { return cmp.Compare(b.light, a.light) })
	top := q.scored[:min(e.o.TopK, len(q.scored))]
	q.res.Candidates.Top += len(top)

	// Step 8: the exact model, the value and the price.
	now := e.o.Now()
	if expired(ctx, now, q.deadline) {
		return Deadline
	}
	if q.deadline.Sub(now) < lightOnlyBelow {
		q.res.LightOnly = true
	} else {
		for i := range top {
			q.candidate(top[i].candidate)
			if est, ok := e.o.Model.Exact(&q.input); ok {
				top[i].estimate = est
			}
		}
	}
	took(&q.res.Stages.Model)

	q.quoted = q.quoted[:0]
	for i := range top {
		c := &top[i]
		campaign := index.Campaign(int(c.n))
		value, ok := pricing.Value(campaign.GetGoal(), campaign.GetGoalPriceMicros(), c.estimate)
		if !ok {
			continue
		}
		creative := campaign.GetCreatives()[c.creative]
		quote, ok := pricing.Price(value, pricing.Auction{
			First:       q.in.AuctionType == openrtb.FirstPrice,
			FloorMicros: imp.FloorMicros,
			CapMicros:   e.capOf(campaign),
			Win:         e.o.Model.Win(q.in.Exchange.Number, openrtb.Size{W: creative.GetWidth(), H: creative.GetHeight()}),
			Grid:        e.o.ShadingGrid,
		})
		if ok {
			q.quoted = append(q.quoted, quoted{candidate: c.candidate, quote: quote, estimate: c.estimate})
		}
	}
	q.res.Candidates.Priced += len(q.quoted)
	if len(q.quoted) == 0 {
		took(&q.res.Stages.Price)
		return LowValue
	}
	slices.SortStableFunc(q.quoted, func(a, b quoted) int {
		switch {
		case a.quote.Better(b.quote):
			return -1
		case b.quote.Better(a.quote):
			return 1
		}
		return 0
	})

	reason := e.reserve(q, imp)
	took(&q.res.Stages.Price)
	return reason
}

// candidate points the input of the model at c and returns its campaign.
func (q *request) candidate(c candidate) *dspv1.Campaign {
	campaign := q.cat.index.Campaign(int(c.n))
	q.input.Campaign, q.input.Creative = campaign, campaign.GetCreatives()[c.creative]
	return campaign
}

func (e *Engine) capOf(c *dspv1.Campaign) int64 {
	return min(c.GetMaxBidMicros(), e.o.GlobalMaxBidMicros)
}

func (q *request) key(n int) lease.Key {
	c := q.cat.index.Campaign(n)
	return lease.Key{AdvertiserID: c.GetAdvertiserId(), CampaignID: c.GetId(), Day: bizclock.Day(q.business, q.cat.zones[n])}
}

// filter returns the candidate and passed, or the filter that refused
// the campaign. From the cheap ones to the dear ones.
func (e *Engine) filter(q *request, imp *openrtb.Imp, n int) (out candidate, stage int) {
	c := q.cat.index.Campaign(n)
	ms := q.business.UnixMilli()
	// Without a number the money of a bid could not be accounted. Without a
	// profile a campaign with segments is out (TZ 5); the index has already
	// refused those of segments_any.
	if q.cat.stops[n].Load() || !c.GetActive() || ms < c.GetStartsMs() || (c.GetEndsMs() != 0 && ms >= c.GetEndsMs()) ||
		c.GetId() == 0 || c.GetAdvertiserId() == 0 ||
		(!q.known && len(c.GetTargeting().GetSegmentsNone()) > 0) {
		return out, failedActive
	}

	key := q.key(n)
	share, ok := e.o.Shares.State(key, q.start)
	if !ok || share.AvailableMicros < c.GetMaxBidMicros() {
		e.o.Shares.Want(key, c.GetMaxBidMicros())
		return out, failedBudget
	}
	if !c.GetPacingAsap() && rand.Uint32N(lease.FullPace) >= share.PacePPM {
		return out, failedPace
	}
	if e.capOf(c) < max(imp.FloorMicros, 1) {
		return out, failedFloor
	}
	creative := slices.IndexFunc(c.GetCreatives(), func(cr *dspv1.Creative) bool {
		return cr.GetId() != 0 && accepts(imp, openrtb.Size{W: cr.GetWidth(), H: cr.GetHeight()}) && !blocked(q.in, cr)
	})
	if creative < 0 {
		return out, failedPolicy
	}
	if count := c.GetFreqCount(); count > 0 {
		window, ok := profile.ShowKey(c.GetId(), c.GetFreqHours(), q.business)
		if !q.known || !ok || q.profile.Shows[window] >= count {
			return out, failedFreq
		}
	}
	return candidate{n: int32(n), creative: int32(creative), pacePPM: share.PacePPM}, passed
}

// accepts reports that the impression takes the size; its sizes are sorted.
func accepts(imp *openrtb.Imp, size openrtb.Size) bool {
	_, found := slices.BinarySearchFunc(imp.Sizes, size, openrtb.CompareSizes)
	return found
}

// shortList is the longest list that is walked through: for a few entries, as
// in an ordinary request, that is cheaper than a binary search.
const shortList = 8

// blocked applies bcat and badv. A blocked category blocks its subcategories
// too: "IAB25" covers "IAB25-3". The lists of the request are sorted sets, as
// openrtb.Parse makes them.
func blocked(r *openrtb.Request, cr *dspv1.Creative) bool {
	if bannedDomain(r.BlockedDomains, cr.GetAdomain()) {
		return true
	}
	for _, category := range cr.GetIabCategories() {
		if bannedCategory(r.BlockedCategories, category) {
			return true
		}
	}
	return false
}

// listed reports whether the sorted set holds s.
func listed(set []string, s string) bool {
	if len(set) <= shortList {
		return slices.Contains(set, s)
	}
	_, found := slices.BinarySearch(set, s)
	return found
}

// bannedDomain reports whether the sorted set of folded names holds the domain,
// whatever its case.
func bannedDomain(set []string, domain string) bool {
	if len(set) <= shortList {
		for _, banned := range set {
			if strings.EqualFold(banned, domain) {
				return true
			}
		}
		return false
	}
	return listed(set, openrtb.FoldDomain(domain))
}

// bannedCategory reports whether the sorted set holds the category or one that
// it is a subcategory of.
func bannedCategory(set []string, category string) bool {
	if len(set) <= shortList {
		for _, banned := range set {
			if rest, ok := strings.CutPrefix(category, banned); ok && (rest == "" || rest[0] == '-') {
				return true
			}
		}
		return false
	}
	// The other way round: each of the few such names is searched for.
	for i := range len(category) {
		if category[i] == '-' && listed(set, category[:i]) {
			return true
		}
	}
	return listed(set, category)
}

// reserve takes the price of the best candidate from its share, or of the next
// one (step 9), and makes the bid.
func (e *Engine) reserve(q *request, imp *openrtb.Imp) Reason {
	attempts := 0
	for _, c := range q.quoted {
		if attempts == maxReserveAttempts {
			break
		}
		campaign := q.cat.index.Campaign(int(c.n))
		price, flags := c.quote.PriceMicros, uint16(0)
		if rand.Uint32N(ppm) < e.o.ExplorePPM {
			price = scalePPM(price, exploreLowPPM+rand.Uint32N(exploreHighPPM-exploreLowPPM+1))
			flags = flagExplore
		}
		price, ok := finalPrice(price, campaign.GetMaxBidMicros(), e.o.GlobalMaxBidMicros, imp.FloorMicros)
		if !ok {
			continue
		}
		key := q.key(int(c.n))
		// One instant for the reservation and the number of the bid: the second
		// of the open bids is BidMS / 1000.
		now := e.o.Now()
		if !e.o.Shares.Reserve(key, price, now) {
			q.res.LeaseRejects++
			attempts++
			continue
		}

		t := token.Token{
			BudgetDay:      key.Day,
			ExchangeID:     q.in.Exchange.Number,
			Flags:          flags,
			AdvertiserID:   key.AdvertiserID,
			CampaignID:     key.CampaignID,
			BidPriceMicros: price,
		}
		creative := campaign.GetCreatives()[c.creative]
		t.CreativeID = creative.GetId()
		openrtb.Stamp(&t, now)

		size := openrtb.Size{W: creative.GetWidth(), H: creative.GetHeight()}
		q.bids = append(q.bids, openrtb.Bid{
			ImpID: imp.ID, Token: t,
			ImageURL: creative.GetImageUrl(), ADomain: creative.GetAdomain(), ERID: creative.GetErid(),
			Width: size.W, Height: size.H,
		})
		q.res.Bids = append(q.res.Bids, Bid{
			ImpID: imp.ID, Token: t, Size: size, FloorMicros: imp.FloorMicros,
			PacePPM: c.pacePPM, Quote: c.quote, Estimate: c.estimate,
		})
		q.won = append(q.won, c.n)
		return ""
	}
	// Every candidate tried has no money left in its share.
	return FilteredBudget
}
