// Package targeting finds the campaigns that accept a bid request (TZ 6.1,
// "Index"). The index is immutable: a new one is built and swapped in.
package targeting

import (
	"math/bits"
	"time"
	"unicode"
	"unicode/utf8"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
)

// Reason says why a campaign of the snapshot is not in the index.
type Reason string

// The closed list of reasons.
const (
	DuplicateID     Reason = "duplicate_id"
	UnknownGoal     Reason = "unknown_goal"
	BadGoalPrice    Reason = "bad_goal_price"
	BadMaxBid       Reason = "bad_max_bid"
	NoCreatives     Reason = "no_creatives"
	UnknownTimezone Reason = "unknown_timezone"
)

const hoursInWeek = 7 * 24

// Size is the size of a banner.
type Size struct{ W, H uint32 }

// Request is what targeting knows about one impression. An empty string or a
// zero number is an absent field: only campaigns without that restriction
// accept it.
type Request struct {
	Exchange   uint32
	Sizes      []Size // any of them
	Region     string
	DeviceType uint32
	OS         string
	Language   string
	Categories []string  // any of them
	Time       time.Time // business time (TZ 5)
	Segments   []uint32  // of the user, empty without a profile
}

// dimension holds a set for every value that some campaign names. Each of them
// also has the campaigns without a restriction, which are all that an unknown
// value gets.
type dimension[K comparable] struct {
	open Set
	by   map[K]Set
}

func newDimension[K comparable](words int) dimension[K] {
	return dimension[K]{open: make(Set, words), by: map[K]Set{}}
}

// put records the value list of campaign n. The zero value of K stands for an
// absent field, so it never matches, but still restricts the campaign.
func (d *dimension[K]) put(n int, values []K) {
	if len(values) == 0 {
		d.open.add(n)
		return
	}
	var zero K
	for _, v := range values {
		if v != zero {
			d.set(v).add(n)
		}
	}
}

func (d *dimension[K]) set(v K) Set {
	s, ok := d.by[v]
	if !ok {
		s = make(Set, len(d.open))
		d.by[v] = s
	}
	return s
}

// finish adds the unrestricted campaigns to every value.
func (d *dimension[K]) finish() {
	for _, s := range d.by {
		s.or(d.open)
	}
}

func (d *dimension[K]) get(v K) Set {
	if s, ok := d.by[v]; ok {
		return s
	}
	return d.open
}

// keepAny leaves in dst the campaigns that accept one of the values.
func (d *dimension[K]) keepAny(dst, scratch Set, values []K) {
	copy(scratch, d.open)
	for _, v := range values {
		if s, ok := d.by[v]; ok {
			scratch.or(s)
		}
	}
	dst.and(scratch)
}

// segment is the campaigns that name one segment: a bitmap, or a list of
// numbers when there are fewer than 1/64 of all campaigns.
type segment struct {
	dense  Set
	sparse []uint32
}

func (s segment) addTo(dst Set) {
	if s.dense != nil {
		dst.or(s.dense)
		return
	}
	for _, n := range s.sparse {
		dst.add(int(n))
	}
}

func (s segment) removeFrom(dst Set) {
	if s.dense != nil {
		for i := range dst {
			dst[i] &^= s.dense[i]
		}
		return
	}
	for _, n := range s.sparse {
		dst.remove(int(n))
	}
}

type zoneHours struct {
	zone  *time.Location
	hours [hoursInWeek]Set // nil: no campaign of the zone runs in this hour
}

// domainRules are the folded domain lists of one campaign. A nil allow map is
// no restriction.
type domainRules struct{ allow, deny map[string]struct{} }

// Index is safe for concurrent use.
type Index struct {
	campaigns []*dspv1.Campaign
	words     int

	exchange   dimension[uint32]
	size       dimension[Size]
	region     dimension[string]
	deviceType dimension[uint32]
	os         dimension[string]
	language   dimension[string]
	category   dimension[string]

	anyHour Set
	zones   []zoneHours // only zones of campaigns limited by hours

	noSegments Set // campaigns without segments_any
	segmentAny map[uint32]segment
	segmentNot map[uint32]segment

	domainLimited Set
	domains       []domainRules
}

// Build indexes the campaigns. Those it cannot serve are left out and counted
// by reason. The others get the numbers 0..Len()-1 in the order given, inactive
// ones too: activity and dates are filters of the caller. The index keeps the
// campaigns, which must not change afterwards.
func Build(campaigns []*dspv1.Campaign) (*Index, map[Reason]int) {
	skipped := map[Reason]int{}
	zones := map[string]*time.Location{} // nil for an unknown name
	seen := make(map[uint32]struct{}, len(campaigns))
	accepted := make([]*dspv1.Campaign, 0, len(campaigns))
	for _, c := range campaigns {
		reason := check(c, seen, zones)
		if reason != "" {
			skipped[reason]++
			continue
		}
		seen[c.GetId()] = struct{}{}
		accepted = append(accepted, c)
	}

	words := (len(accepted) + 63) / 64
	x := &Index{
		campaigns:     accepted,
		words:         words,
		exchange:      newDimension[uint32](words),
		size:          newDimension[Size](words),
		region:        newDimension[string](words),
		deviceType:    newDimension[uint32](words),
		os:            newDimension[string](words),
		language:      newDimension[string](words),
		category:      newDimension[string](words),
		anyHour:       make(Set, words),
		noSegments:    make(Set, words),
		domainLimited: make(Set, words),
		domains:       make([]domainRules, len(accepted)),
	}
	zoneAt := map[string]int{}
	segmentAny, segmentNot := map[uint32][]uint32{}, map[uint32][]uint32{}
	for n, c := range accepted {
		t := c.GetTargeting()
		x.exchange.put(n, t.GetExchangeIds())
		for _, cr := range c.GetCreatives() {
			if cr.GetWidth() != 0 && cr.GetHeight() != 0 {
				x.size.set(Size{cr.GetWidth(), cr.GetHeight()}).add(n)
			}
		}
		x.region.put(n, t.GetRegions())
		x.deviceType.put(n, t.GetDeviceTypes())
		x.os.put(n, foldAll(t.GetOs()))
		x.language.put(n, foldAll(t.GetLanguages()))
		x.category.put(n, t.GetIabCategories())

		if len(t.GetHours()) == 0 {
			x.anyHour.add(n)
		} else {
			name := c.GetTimezone()
			i, ok := zoneAt[name]
			if !ok {
				i = len(x.zones)
				zoneAt[name] = i
				x.zones = append(x.zones, zoneHours{zone: zones[name]})
			}
			for _, h := range t.GetHours() {
				if h >= hoursInWeek {
					continue
				}
				if x.zones[i].hours[h] == nil {
					x.zones[i].hours[h] = make(Set, words)
				}
				x.zones[i].hours[h].add(n)
			}
		}

		if len(t.GetSegmentsAny()) == 0 {
			x.noSegments.add(n)
		}
		listSegments(segmentAny, n, t.GetSegmentsAny())
		listSegments(segmentNot, n, t.GetSegmentsNone())

		allow, deny := domainSet(t.GetDomainsAllow()), domainSet(t.GetDomainsDeny())
		if allow != nil || deny != nil {
			x.domains[n] = domainRules{allow, deny}
			x.domainLimited.add(n)
		}
	}
	x.exchange.finish()
	x.size.finish()
	x.region.finish()
	x.deviceType.finish()
	x.os.finish()
	x.language.finish()
	x.category.finish()
	x.segmentAny = segments(segmentAny, len(accepted), words)
	x.segmentNot = segments(segmentNot, len(accepted), words)
	return x, skipped
}

func check(c *dspv1.Campaign, seen map[uint32]struct{}, zones map[string]*time.Location) Reason {
	if _, ok := seen[c.GetId()]; ok {
		return DuplicateID
	}
	switch c.GetGoal() {
	case dspv1.Goal_GOAL_CPM, dspv1.Goal_GOAL_CPC, dspv1.Goal_GOAL_CPA:
	default:
		return UnknownGoal
	}
	switch {
	case c.GetGoalPriceMicros() <= 0:
		return BadGoalPrice
	case c.GetMaxBidMicros() <= 0:
		return BadMaxBid
	case len(c.GetCreatives()) == 0:
		return NoCreatives
	}
	zone, ok := zones[c.GetTimezone()]
	if !ok {
		zone, _ = bizclock.LoadLocation(c.GetTimezone()) // nil with an error
		zones[c.GetTimezone()] = zone
	}
	if zone == nil {
		return UnknownTimezone
	}
	return ""
}

// listSegments appends n to the list of each segment once. n only grows.
func listSegments(lists map[uint32][]uint32, n int, ids []uint32) {
	for _, id := range ids {
		if l := lists[id]; len(l) == 0 || l[len(l)-1] != uint32(n) {
			lists[id] = append(l, uint32(n))
		}
	}
}

func segments(lists map[uint32][]uint32, campaigns, words int) map[uint32]segment {
	out := make(map[uint32]segment, len(lists))
	for id, l := range lists {
		if len(l)*64 < campaigns {
			out[id] = segment{sparse: l}
			continue
		}
		s := make(Set, words)
		for _, n := range l {
			s.add(int(n))
		}
		out[id] = segment{dense: s}
	}
	return out
}

// appendFold appends s in lower case: OS, language and domains ignore case. It
// lets Match and FilterDomains look up a map without allocating.
func appendFold(dst []byte, s string) []byte {
	for _, r := range s {
		dst = utf8.AppendRune(dst, unicode.ToLower(r))
	}
	return dst
}

func fold(s string) string { return string(appendFold(nil, s)) }

func foldAll(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = fold(v)
	}
	return out
}

// domainSet is nil for an empty list. A list of empty strings only is a
// restriction that nothing satisfies.
func domainSet(list []string) map[string]struct{} {
	if len(list) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(list))
	for _, d := range list {
		if d != "" {
			set[fold(d)] = struct{}{}
		}
	}
	return set
}

// Len returns the number of campaigns in the index.
func (x *Index) Len() int { return len(x.campaigns) }

// Words returns the length of a Set for this index.
func (x *Index) Words() int { return x.words }

// Campaign returns the campaign with the number n of 0..Len()-1. It must not be
// changed.
func (x *Index) Campaign(n int) *dspv1.Campaign { return x.campaigns[n] }

// HasSupply reports whether any campaign accepts the exchange and one of the
// sizes: the quick refusal before the profile is read (TZ 6.1, step 3).
func (x *Index) HasSupply(exchange uint32, sizes []Size) bool {
	ex := x.exchange.get(exchange)
	for _, size := range sizes {
		s := x.size.get(size)
		for i := range ex {
			if ex[i]&s[i] != 0 {
				return true
			}
		}
	}
	return false
}

// Match returns the campaigns that accept the request, domain lists aside. The
// result is dst cut to Words(). dst and scratch are two different sets of the
// caller with a capacity of at least Words(); their content does not matter and
// Match allocates nothing.
func (x *Index) Match(dst, scratch Set, r *Request) Set {
	dst, scratch = dst[:x.words], scratch[:x.words]
	copy(dst, x.exchange.get(r.Exchange))
	x.size.keepAny(dst, scratch, r.Sizes)
	dst.and(x.region.get(r.Region))
	dst.and(x.deviceType.get(r.DeviceType))

	var buf [64]byte
	s, ok := x.os.by[string(appendFold(buf[:0], r.OS))]
	if !ok {
		s = x.os.open
	}
	dst.and(s)
	s, ok = x.language.by[string(appendFold(buf[:0], r.Language))]
	if !ok {
		s = x.language.open
	}
	dst.and(s)

	x.category.keepAny(dst, scratch, r.Categories)
	x.keepHour(dst, scratch, r.Time)
	x.keepSegments(dst, scratch, r.Segments)
	return dst
}

// keepHour joins over the zones the campaigns of the hour of the week that the
// moment has there.
func (x *Index) keepHour(dst, scratch Set, t time.Time) {
	copy(scratch, x.anyHour)
	for i := range x.zones {
		z := &x.zones[i]
		if s := z.hours[hourOfWeek(t.In(z.zone))]; s != nil {
			scratch.or(s)
		}
	}
	dst.and(scratch)
}

// hourOfWeek is 0 from Monday 00:00 to 167 until Sunday 24:00.
func hourOfWeek(t time.Time) int {
	return (int(t.Weekday())+6)%7*24 + t.Hour()
}

func (x *Index) keepSegments(dst, scratch Set, user []uint32) {
	copy(scratch, x.noSegments)
	for _, id := range user {
		x.segmentAny[id].addTo(scratch)
	}
	dst.and(scratch)
	for _, id := range user {
		x.segmentNot[id].removeFrom(dst)
	}
}

// FilterDomains removes from a result of Match the campaigns whose domain lists
// reject the domain of the site or app. Subdomains are not considered. It is a
// step of its own so that the caller can tell this refusal from the others.
func (x *Index) FilterDomains(set Set, domain string) {
	var buf [256]byte
	key := appendFold(buf[:0], domain)
	set = set[:x.words]
	for i := range set {
		for w := set[i] & x.domainLimited[i]; w != 0; w &= w - 1 {
			n := i*64 + bits.TrailingZeros64(w)
			rules := &x.domains[n]
			if rules.allow != nil {
				if _, ok := rules.allow[string(key)]; !ok {
					set.remove(n)
					continue
				}
			}
			if _, denied := rules.deny[string(key)]; denied {
				set.remove(n)
			}
		}
	}
}
