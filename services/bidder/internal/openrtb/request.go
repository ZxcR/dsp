// Package openrtb turns an OpenRTB 2.6 bid request into what the engine of the
// bidder works with, and the decision of the engine into the response of the
// exchange with its links and tokens (TZ 6.1). It knows nothing about HTTP.
package openrtb

import (
	"cmp"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"dsp-lab/platform/money"
	"dsp-lab/platform/token"
)

// Auction types of the field "at".
const (
	FirstPrice  = 1
	SecondPrice = 2
)

// Exchange is what the package needs to know about an exchange.
type Exchange struct {
	Number             uint16
	Currency           string // ISO 4217
	DefaultAuctionType uint8  // FirstPrice or SecondPrice
	SendsBurl          bool
}

// Reason tells why an impression is skipped: a value of the closed list of TZ 6.1.
type Reason string

// Reasons of a skipped impression.
const (
	UnsupportedImp Reason = "unsupported_imp"
	NoSize         Reason = "no_size"
)

// ErrBadRequest is the error of Parse, answered with status 400. Its text never
// quotes the request.
var ErrBadRequest = errors.New("openrtb: bad request")

// Request is a parsed bid request. It keeps no IP address and no User-Agent.
type Request struct {
	ID          string
	Exchange    Exchange
	TMaxMS      int64 // 0 = not given
	AuctionType uint8 // FirstPrice or SecondPrice
	Imps        []Imp // the impressions to bid on, in the order of the request
	Skipped     []Skipped
	// LastSkipped reports that the last impression looked at is in Skipped:
	// the two lists alone do not keep the order of the request.
	LastSkipped bool

	// From "site", or from "app" when there is no site.
	Domain      string
	PublisherID string
	Categories  []string

	Country    string
	Region     string
	DeviceType uint32 // 0 = not given
	OS         string
	Language   string

	// The lists of what the exchange forbids are sorted and without repeats:
	// they are searched for every candidate.
	BlockedCategories []string // bcat
	BlockedDomains    []string // badv, folded by FoldDomain, without empty ones

	// UserID is zero without consent (TZ 5).
	UserID  token.UserID
	Consent bool
}

// Imp is one banner impression.
type Imp struct {
	ID          string
	Sizes       []Size // never empty, sorted by CompareSizes, no repeats
	FloorMicros int64  // for one impression, never negative
	Pos         int    // banner.pos, 0 = not given
}

// Size of a banner.
type Size struct{ W, H uint32 }

// Skipped is an impression that gets no bid because of the request itself.
type Skipped struct {
	ImpID  string
	Reason Reason
}

// restriction is a flag that forbids the use of the user's data. Only an absent
// field or the number 0 leaves it unset: null, another type or another number
// count as set. Once set it stays set, whatever repeats of the key follow.
type restriction bool

// UnmarshalJSON implements json.Unmarshaler.
func (r *restriction) UnmarshalJSON(b []byte) error {
	if string(b) != "0" {
		*r = true
	}
	return nil
}

type wireRequest struct {
	ID     string            `json:"id"`
	Imp    []json.RawMessage `json:"imp"`
	TMax   int64             `json:"tmax"`
	At     int64             `json:"at"`
	Cur    []string          `json:"cur"`
	Site   *wireSite         `json:"site"`
	App    *wireSite         `json:"app"`
	BCat   []string          `json:"bcat"`
	BAdv   []string          `json:"badv"`
	Regs   wireRegs          `json:"regs"`
	User   wireUser          `json:"user"`
	Device wireDevice        `json:"device"`
}

type wireSite struct {
	Domain    string   `json:"domain"`
	Cat       []string `json:"cat"`
	Publisher struct {
		ID string `json:"id"`
	} `json:"publisher"`
}

type wireDevice struct {
	Geo struct {
		Country string `json:"country"`
		Region  string `json:"region"`
	} `json:"geo"`
	DeviceType uint32      `json:"devicetype"`
	OS         string      `json:"os"`
	Language   string      `json:"language"`
	LMT        restriction `json:"lmt"`
	DNT        restriction `json:"dnt"`
}

type wireRegs struct {
	COPPA restriction `json:"coppa"`
	GDPR  restriction `json:"gdpr"`
	Ext   struct {
		GDPR restriction `json:"gdpr"`
	} `json:"ext"`
}

type wireUser struct {
	BuyerUID string `json:"buyeruid"`
	Consent  string `json:"consent"`
}

type wireImp struct {
	BidFloor    json.RawMessage `json:"bidfloor"` // the text of the number, never a float
	BidFloorCur string          `json:"bidfloorcur"`
	Banner      *wireBanner     `json:"banner"`
}

type wireBanner struct {
	W      uint32 `json:"w"`
	H      uint32 `json:"h"`
	Format []struct {
		W uint32 `json:"w"`
		H uint32 `json:"h"`
	} `json:"format"`
	Pos int `json:"pos"`
}

// Parse reads the body of a bid request of the exchange ex. Only the first
// maxImps impressions are looked at. An error wraps ErrBadRequest: the body is
// not JSON, a field of the request has a wrong type, or there is no id, imp or
// imp[].id. A fault inside one impression only skips that impression.
func Parse(body []byte, ex Exchange, maxImps int) (*Request, error) {
	var w wireRequest
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, badRequest(err)
	}
	if w.ID == "" {
		return nil, fmt.Errorf("%w: no id", ErrBadRequest)
	}
	if len(w.Imp) == 0 {
		return nil, fmt.Errorf("%w: no imp", ErrBadRequest)
	}

	r := &Request{
		ID:                w.ID,
		Exchange:          ex,
		TMaxMS:            max(w.TMax, 0),
		AuctionType:       ex.DefaultAuctionType,
		Country:           w.Device.Geo.Country,
		Region:            w.Device.Geo.Region,
		DeviceType:        w.Device.DeviceType,
		OS:                w.Device.OS,
		Language:          w.Device.Language,
		BlockedCategories: sortedSet(w.BCat),
		BlockedDomains:    domainSet(w.BAdv),
	}
	if w.At == FirstPrice || w.At == SecondPrice {
		r.AuctionType = uint8(w.At)
	}
	if site := cmp.Or(w.Site, w.App); site != nil {
		r.Domain, r.PublisherID, r.Categories = site.Domain, site.Publisher.ID, site.Cat
	}
	r.UserID, r.Consent = consent(&w)

	// "cur" lists the currencies the exchange accepts for bids.
	foreign := len(w.Cur) > 0 && !slices.Contains(w.Cur, ex.Currency)
	for i, raw := range w.Imp {
		var id struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &id); err != nil {
			return nil, badRequest(err)
		}
		if id.ID == "" {
			return nil, fmt.Errorf("%w: no imp.id", ErrBadRequest)
		}
		if i >= maxImps {
			continue
		}
		imp, reason := parseImp(raw, ex.Currency)
		if foreign {
			reason = UnsupportedImp
		}
		r.LastSkipped = reason != ""
		if reason != "" {
			r.Skipped = append(r.Skipped, Skipped{ImpID: id.ID, Reason: reason})
			continue
		}
		imp.ID = id.ID
		r.Imps = append(r.Imps, imp)
	}
	return r, nil
}

// CompareSizes orders sizes by width, then height.
func CompareSizes(a, b Size) int { return cmp.Or(cmp.Compare(a.W, b.W), cmp.Compare(a.H, b.H)) }

// FoldDomain returns the form in which domains are compared without regard to
// case: two names are equal under strings.EqualFold if and only if their forms
// are equal. A name that is in that form already, as a lower case one, is
// returned as it is, without an allocation.
func FoldDomain(domain string) string {
	// The usual name, without the cost of going through its runes one by one:
	// with a long badv the engine asks this for every candidate.
	for i := range len(domain) {
		if c := domain[i]; c >= utf8.RuneSelf || ('A' <= c && c <= 'Z') {
			return strings.Map(foldRune, domain)
		}
	}
	return domain
}

// foldRune picks one rune of those that differ only in case: the lower case one
// of the smallest, where that is one of them, else the smallest itself.
func foldRune(r rune) rune {
	if r < utf8.RuneSelf {
		return unicode.ToLower(r)
	}
	smallest := r
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		smallest = min(smallest, f)
	}
	lower := unicode.ToLower(smallest)
	for f := unicode.SimpleFold(smallest); f != smallest; f = unicode.SimpleFold(f) {
		if f == lower {
			return lower
		}
	}
	return smallest
}

// sortedSet sorts the list in place and drops the repeats.
func sortedSet(list []string) []string {
	slices.Sort(list)
	return slices.Compact(list)
}

// domainSet folds the names, drops the empty ones and makes a sorted set.
func domainSet(list []string) []string {
	for i, name := range list {
		list[i] = FoldDomain(name)
	}
	return sortedSet(slices.DeleteFunc(list, func(name string) bool { return name == "" }))
}

// badRequest keeps the name of the field and drops the rest of the error of
// encoding/json, which may quote the request.
func badRequest(err error) error {
	var wrong *json.UnmarshalTypeError
	if errors.As(err, &wrong) {
		return fmt.Errorf("%w: wrong type of field %q", ErrBadRequest, wrong.Field)
	}
	return fmt.Errorf("%w: not JSON", ErrBadRequest)
}

func parseImp(raw []byte, currency string) (Imp, Reason) {
	var w wireImp
	if err := json.Unmarshal(raw, &w); err != nil {
		return Imp{}, UnsupportedImp
	}
	if w.Banner == nil || (w.BidFloorCur != "" && w.BidFloorCur != currency) {
		return Imp{}, UnsupportedImp
	}
	imp := Imp{Pos: w.Banner.Pos}
	if text := string(w.BidFloor); text != "" && text != "null" {
		// Negative, too large and not a number at all (decision 003).
		micros, err := money.MicrosFromBidFloor(text)
		if err != nil {
			return Imp{}, UnsupportedImp
		}
		imp.FloorMicros = micros
	}

	add := func(width, height uint32) {
		if width > 0 && height > 0 {
			imp.Sizes = append(imp.Sizes, Size{width, height})
		}
	}
	add(w.Banner.W, w.Banner.H)
	for _, f := range w.Banner.Format {
		add(f.W, f.H)
	}
	if len(imp.Sizes) == 0 {
		return Imp{}, NoSize
	}
	// Sorting keeps the time of a long list of formats from growing as its square.
	slices.SortFunc(imp.Sizes, CompareSizes)
	imp.Sizes = slices.Compact(imp.Sizes)
	return imp, ""
}

// consent applies TZ 5. An all-zero buyeruid is refused too: zero bytes mean
// "no user" in the token.
func consent(w *wireRequest) (token.UserID, bool) {
	regs := w.Regs
	gdpr := bool(regs.GDPR || regs.Ext.GDPR)
	if bool(regs.COPPA || w.Device.LMT || w.Device.DNT) || (gdpr && w.User.Consent == "") {
		return token.UserID{}, false
	}
	var id token.UserID
	if len(w.User.BuyerUID) != hex.EncodedLen(len(id)) {
		return token.UserID{}, false
	}
	if _, err := hex.Decode(id[:], []byte(w.User.BuyerUID)); err != nil || id == (token.UserID{}) {
		return token.UserID{}, false
	}
	return id, true
}
