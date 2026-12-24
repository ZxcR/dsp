package openrtb

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	"dsp-lab/platform/money"
	"dsp-lab/platform/token"
)

// priceMacro is replaced by the exchange with the price of the auction.
const priceMacro = "${AUCTION_PRICE}"

// Stamp gives a bid its new number, a UUIDv7 of the technical time now, and
// sets BidMS to the same millisecond. Call it once for every bid: the number is
// the key of all its events and the nonce of its token.
func Stamp(t *token.Token, now time.Time) {
	ms := uint64(now.UnixMilli())
	var id [16]byte
	_, _ = rand.Read(id[6:]) // never fails: the program stops instead
	var be [8]byte
	binary.BigEndian.PutUint64(be[:], ms)
	copy(id[:6], be[2:])
	id[6] = 0x70 | id[6]&0x0f // version 7
	id[8] = 0x80 | id[8]&0x3f // variant of RFC 9562
	t.BidID, t.BidMS = id, ms
}

// Bid is one bid of the engine.
type Bid struct {
	ImpID string
	// Token holds the numbers and the price of the bid; "price", "id", "cid" and
	// "crid" of the response are taken from it. The engine calls Stamp, which
	// sets BidID and BidMS, and must fill BudgetDay, AdvertiserID, CampaignID,
	// CreativeID and BidPriceMicros, all non-zero, and Flags (0 is a valid
	// value). ExchangeID and UserID are overwritten from the Request.
	Token token.Token

	// The fields of the creative. They are data of the advertiser.
	ImageURL string
	ADomain  string
	ERID     string // empty = none
	Width    uint32
	Height   uint32
}

// text is what printing and logging show: no token and no user number.
func (b Bid) text() string {
	return fmt.Sprintf("bid{imp=%q campaign=%d creative=%d price_micros=%d}",
		b.ImpID, b.Token.CampaignID, b.Token.CreativeID, b.Token.BidPriceMicros)
}

// Format implements fmt.Formatter.
func (b Bid) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, b.text()) }

// LogValue implements slog.LogValuer.
func (b Bid) LogValue() slog.Value { return slog.StringValue(b.text()) }

// MarshalText implements encoding.TextMarshaler, so that a slice of bids logged
// as JSON shows no token either.
func (b Bid) MarshalText() ([]byte, error) { return []byte(b.text()), nil }

// Builder writes the responses. It is safe for concurrent use.
type Builder struct {
	keys     *token.Keyring
	eventURL string
	expS     int
}

// NewBuilder takes the keys of the tokens, the start of the links of tracker
// (bidder.event_url) and the value of "exp" (budget.bid_exp_s).
func NewBuilder(keys *token.Keyring, eventURL string, expS int) (*Builder, error) {
	u, err := url.Parse(eventURL)
	// The value goes into markup as it is, so it may hold nothing to escape.
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		strings.ContainsAny(eventURL, "\"'<>&$?# \t\r\n") {
		return nil, errors.New("openrtb: event URL must be a plain http or https address")
	}
	if keys == nil || expS <= 0 {
		return nil, errors.New("openrtb: no token keys or exp not positive")
	}
	return &Builder{keys: keys, eventURL: strings.TrimRight(eventURL, "/"), expS: expS}, nil
}

type wireResponse struct {
	ID      string        `json:"id"`
	BidID   string        `json:"bidid"`
	Cur     string        `json:"cur"`
	SeatBid []wireSeatBid `json:"seatbid"`
}

type wireSeatBid struct {
	Seat string    `json:"seat"`
	Bid  []wireBid `json:"bid"`
}

type wireBid struct {
	ID      string      `json:"id"`
	ImpID   string      `json:"impid"`
	Price   json.Number `json:"price"`
	NURL    string      `json:"nurl"`
	BURL    string      `json:"burl,omitempty"`
	ADM     string      `json:"adm"`
	ADomain []string    `json:"adomain,omitempty"`
	CID     string      `json:"cid"`
	CrID    string      `json:"crid"`
	W       uint32      `json:"w"`
	H       uint32      `json:"h"`
	Exp     int         `json:"exp"`
	Ext     *wireExt    `json:"ext,omitempty"`
}

type wireExt struct {
	NROA struct {
		ERID string `json:"erid"`
	} `json:"nroa"`
}

// Build returns the body of the response to req. Bids are grouped by
// advertiser, seats in the order of their first bid; "bidid" is the number of
// the first bid. An error means a mistake of the caller: no bids (the answer is
// then 204), a bid without Stamp, two bids with one number, a price that is
// not positive or a zero BudgetDay, AdvertiserID, CampaignID or CreativeID.
//
// Never pass one bid to Build a second time: its number is the nonce of its
// token. Build sees repeats within one call only.
//
// The body carries the tokens: do not log it.
func (b *Builder) Build(req *Request, bids []Bid) ([]byte, error) {
	if len(bids) == 0 {
		return nil, errors.New("openrtb: no bids")
	}
	res := wireResponse{ID: req.ID, Cur: req.Exchange.Currency}
	seats := make(map[uint32]int, len(bids))
	numbers := make(map[[16]byte]bool, len(bids))
	for i := range bids {
		bid := &bids[i]
		t := bid.Token // a copy: the caller's bid stays as it was
		t.ExchangeID, t.UserID = req.Exchange.Number, req.UserID

		if !stamped(t) || numbers[t.BidID] {
			// Sealing two contents under one number would repeat the nonce.
			return nil, errors.New("openrtb: bid without a number of its own")
		}
		numbers[t.BidID] = true
		if t.BidPriceMicros <= 0 {
			return nil, errors.New("openrtb: bid price is not positive")
		}
		if t.BudgetDay == 0 || t.AdvertiserID == 0 || t.CampaignID == 0 || t.CreativeID == 0 {
			// The money of such a bid could not be accounted.
			return nil, errors.New("openrtb: bid without a budget day, advertiser, campaign or creative")
		}
		price, err := money.CPMFromMicros(t.BidPriceMicros)
		if err != nil {
			return nil, fmt.Errorf("openrtb: price of a bid: %w", err)
		}

		id := hex.EncodeToString(t.BidID[:])
		sealed := b.keys.Seal(t)
		out := wireBid{
			ID:    id,
			ImpID: bid.ImpID,
			Price: json.Number(price),
			NURL:  b.eventURL + "/v1/win?p=" + priceMacro + "&t=" + sealed,
			ADM:   b.markup(sealed, bid),
			CID:   strconv.FormatUint(uint64(t.CampaignID), 10),
			CrID:  strconv.FormatUint(uint64(t.CreativeID), 10),
			W:     bid.Width,
			H:     bid.Height,
			Exp:   b.expS,
		}
		if req.Exchange.SendsBurl {
			out.BURL = b.eventURL + "/v1/bill?p=" + priceMacro + "&t=" + sealed
		}
		if bid.ADomain != "" {
			out.ADomain = []string{bid.ADomain}
		}
		if bid.ERID != "" {
			out.Ext = &wireExt{}
			out.Ext.NROA.ERID = bid.ERID
		}

		seat, ok := seats[t.AdvertiserID]
		if !ok {
			seat = len(res.SeatBid)
			seats[t.AdvertiserID] = seat
			res.SeatBid = append(res.SeatBid, wireSeatBid{Seat: strconv.FormatUint(uint64(t.AdvertiserID), 10)})
		}
		res.SeatBid[seat].Bid = append(res.SeatBid[seat].Bid, out)
		if i == 0 {
			res.BidID = id
		}
	}
	body, err := json.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("openrtb: encoding the response: %w", err)
	}
	return body, nil
}

// stamped reports that the number of the bid is a UUIDv7 of the time BidMS.
func stamped(t token.Token) bool {
	var be [8]byte
	copy(be[2:], t.BidID[:6])
	return t.BidID[6]>>4 == 7 && binary.BigEndian.Uint64(be[:]) == t.BidMS
}

// markup is "adm": the banner with its click link and the pixel of the show.
func (b *Builder) markup(sealed string, bid *Bid) string {
	// "$" becomes a character reference too, so that the exchange finds no macro
	// in the address of the advertiser; a browser reads it as "$" again.
	image := strings.ReplaceAll(html.EscapeString(bid.ImageURL), "$", "&#36;")
	return `<a href="` + b.eventURL + `/v1/click?t=` + sealed + `" target="_blank"><img src="` + image +
		`" width="` + strconv.FormatUint(uint64(bid.Width), 10) +
		`" height="` + strconv.FormatUint(uint64(bid.Height), 10) +
		`"></a><img src="` + b.eventURL + `/v1/imp?t=` + sealed + `" width="1" height="1">`
}
