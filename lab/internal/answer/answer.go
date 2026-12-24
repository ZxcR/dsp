// Package answer checks a bid response the way the exchange sees it (TZ 7.1,
// 6.1). The code is the reading of the laboratory: it shares nothing with the
// bidder. Money is whole micro-units.
package answer

import (
	"encoding/json"
	"math/big"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"dsp-lab/platform/money"
)

// Reason is why a response is invalid. The list is closed.
type Reason string

// The reasons.
const (
	OK          Reason = ""
	BadStatus   Reason = "status"
	BadBody     Reason = "body"
	BadID       Reason = "id"
	BadBid      Reason = "bid_id"
	BadImp      Reason = "imp_id"
	BadCampaign Reason = "campaign"
	BadCreative Reason = "creative"
	BadCurrency Reason = "currency"
	BadPrice    Reason = "price"
	BelowFloor  Reason = "below_floor"
	BadSize     Reason = "size"
	BadNURL     Reason = "nurl"
	BadBURL     Reason = "burl"
	ExtraBURL   Reason = "burl_not_wanted"
	BadMarkup   Reason = "adm"
	BadAdomain  Reason = "adomain"
	Blocked     Reason = "blocked_adomain"
)

// Reasons are all of them, for the labels of a metric.
var Reasons = []Reason{
	BadStatus, BadBody, BadID, BadBid, BadImp, BadCampaign, BadCreative, BadCurrency, BadPrice,
	BelowFloor, BadSize, BadNURL, BadBURL, ExtraBURL, BadMarkup, BadAdomain, Blocked,
}

// priceMacro is replaced by the exchange with the clearing price.
const priceMacro = "${AUCTION_PRICE}"

// Expect is what the request of the exchange allows.
type Expect struct {
	RequestID, ImpID string
	Currency         string
	FloorMicros      int64
	// Width and Height are the only size of the request, zero for an impression
	// without a banner: then no bid fits.
	Width, Height int
	BlockedAdv    []string // badv of the request
	SendsBURL     bool
	Campaigns     int // campaigns are numbered 1..Campaigns
}

// Bid is a valid bid.
type Bid struct {
	ID          string // 32 hex digits, a UUIDv7
	CampaignID  uint32
	PriceMicros int64 // for one impression
}

type response struct {
	ID      string `json:"id"`
	Cur     string `json:"cur"`
	SeatBid []struct {
		Bid []bid `json:"bid"`
	} `json:"seatbid"`
}

type bid struct {
	ID      string          `json:"id"`
	ImpID   string          `json:"impid"`
	Price   json.RawMessage `json:"price"`
	NURL    string          `json:"nurl"`
	BURL    *string         `json:"burl"`
	Markup  string          `json:"adm"`
	Adomain []string        `json:"adomain"`
	CID     string          `json:"cid"`
	CrID    string          `json:"crid"`
	W       int             `json:"w"`
	H       int             `json:"h"`
}

var bidID = regexp.MustCompile(`^[0-9a-f]{12}7[0-9a-f]{3}[89ab][0-9a-f]{15}$`)

// Check reads a response. A 204 is a valid answer without a bid: the Bid is nil
// and the reason is OK. The request has one impression, so one bid is allowed.
//
// An invalid answer gives its reason and, if the id, the price and the campaign
// of its first bid can be read, that Bid too: the row keeps it, so that the
// failure can be looked up by bid_id. Only the reason says whether it counts.
func Check(status int, body []byte, want *Expect) (*Bid, Reason) {
	if status == http.StatusNoContent {
		return nil, OK
	}
	if status != http.StatusOK {
		return nil, BadStatus
	}
	var r response
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, BadBody
	}
	var bids []bid
	for _, s := range r.SeatBid {
		bids = append(bids, s.Bid...)
	}
	var read *Bid
	if len(bids) > 0 {
		read = readBid(&bids[0])
	}
	if reason := check(&r, bids, want); reason != OK {
		return read, reason
	}
	return read, OK
}

// anyID is a bid_id that the table takes, a UUIDv7 or not.
var anyID = regexp.MustCompile(`^([0-9a-fA-F]{32}|[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})$`)

// readBid is nil if the id, the price or the campaign cannot be read.
func readBid(b *bid) *Bid {
	campaign, errCampaign := strconv.ParseUint(b.CID, 10, 32)
	micros, errPrice := money.MicrosFromAuctionPrice(string(b.Price))
	if !anyID.MatchString(b.ID) || errCampaign != nil || errPrice != nil || micros <= 0 {
		return nil
	}
	return &Bid{ID: b.ID, CampaignID: uint32(campaign), PriceMicros: micros}
}

func check(r *response, bids []bid, want *Expect) Reason {
	if r.ID != want.RequestID {
		return BadID
	}
	if len(bids) == 0 {
		return BadBody
	}
	if len(bids) > 1 {
		return BadImp
	}
	b := &bids[0]
	if r.Cur != want.Currency {
		return BadCurrency
	}
	if !bidID.MatchString(b.ID) {
		return BadBid
	}
	if b.ImpID != want.ImpID {
		return BadImp
	}
	campaign, err := strconv.ParseUint(b.CID, 10, 32)
	if err != nil || campaign == 0 || campaign > uint64(want.Campaigns) {
		return BadCampaign
	}
	if b.CrID == "" {
		return BadCreative
	}
	// The raw text of the number: a string, null or nothing is refused.
	micros, err := money.MicrosFromAuctionPrice(string(b.Price))
	if err != nil || micros <= 0 {
		return BadPrice
	}
	// The raw number is compared exactly: rounding to micro-units would let a
	// price just under the floor pass. platform/money has accepted it and it is
	// not zero, so its exponent is small.
	price, ok := new(big.Rat).SetString(string(b.Price))
	// A price has up to 4 decimal places (TZ 5 and 6.1).
	if !ok || !new(big.Rat).Mul(price, big.NewRat(10_000, 1)).IsInt() {
		return BadPrice
	}
	if price.Cmp(big.NewRat(want.FloorMicros, 1000)) < 0 {
		return BelowFloor
	}
	if want.Width == 0 || b.W != want.Width || b.H != want.Height {
		return BadSize
	}
	if reason := links(b, want.SendsBURL); reason != OK {
		return reason
	}
	if len(b.Adomain) == 0 || slices.Contains(b.Adomain, "") {
		return BadAdomain
	}
	for _, domain := range b.Adomain {
		if slices.ContainsFunc(want.BlockedAdv, func(blocked string) bool { return strings.EqualFold(blocked, domain) }) {
			return Blocked
		}
	}
	return OK
}

// links checks the macros and that all links of a bid carry one token (TZ 6.1).
func links(b *bid, sendsBURL bool) Reason {
	token := tokenOf(b.NURL)
	if !strings.Contains(b.NURL, priceMacro) || token == "" {
		return BadNURL
	}
	switch {
	case !sendsBURL && b.BURL != nil:
		return ExtraBURL
	case sendsBURL && (b.BURL == nil || !strings.Contains(*b.BURL, priceMacro) || tokenOf(*b.BURL) != token):
		return BadBURL
	}
	for _, path := range []string{"/v1/click?t=", "/v1/imp?t="} {
		_, rest, found := strings.Cut(b.Markup, path)
		if !found || tokenPrefix(rest) != token {
			return BadMarkup
		}
	}
	return OK
}

// tokenOf is the parameter t of a link. The link is not parsed as a URL: the
// macro in it is not a legal character.
func tokenOf(link string) string {
	_, query, _ := strings.Cut(link, "?")
	for part := range strings.SplitSeq(query, "&") {
		if value, ok := strings.CutPrefix(part, "t="); ok {
			return value
		}
	}
	return ""
}

// tokenPrefix is the run of base64url characters at the start of s.
func tokenPrefix(s string) string {
	i := strings.IndexFunc(s, func(r rune) bool {
		return r != '-' && r != '_' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z')
	})
	if i < 0 {
		return s
	}
	return s[:i]
}

// exampleBytes is how much of a body an example keeps.
const exampleBytes = 2048

var (
	// A link parameter t, also with & written as \u0026 or &amp;.
	linkToken = regexp.MustCompile(`(\?|&|\\u0026|&amp;)t=[^&"'\\<>\s]+`)
	// A token is 114 characters of base64url; request and bid ids are 32.
	longRun = regexp.MustCompile(`[A-Za-z0-9_-]{40,}`)
)

// Redact makes a body fit to be kept as an example: without tokens and without
// the numbers of the user given in secrets (TZ 4, I9).
func Redact(body []byte, secrets ...string) string {
	s := linkToken.ReplaceAllString(string(body), "${1}t=***")
	s = longRun.ReplaceAllString(s, "***")
	for _, secret := range secrets {
		if secret != "" {
			s = regexp.MustCompile(`(?i)`+regexp.QuoteMeta(secret)).ReplaceAllString(s, "***")
		}
	}
	if len(s) > exampleBytes {
		s = s[:exampleBytes]
	}
	return strings.ToValidUTF8(s, "")
}
