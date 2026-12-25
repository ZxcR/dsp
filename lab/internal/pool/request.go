package pool

import (
	"encoding/json"
	"regexp"
	"strconv"

	"dsp-lab/lab/internal/choices"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
)

// The request of OpenRTB 2.6, the fields of TZ 6.1 and of the example
// api/openrtb/examples/request-banner.json.
type (
	bidRequest struct {
		ID     string   `json:"id"`
		At     int      `json:"at"`
		Tmax   int      `json:"tmax"`
		Cur    []string `json:"cur"`
		Imp    []imp    `json:"imp"`
		Site   site     `json:"site"`
		Device dev      `json:"device"`
		User   user     `json:"user"`
		Regs   regs     `json:"regs"`
		Bcat   []string `json:"bcat"`
		Badv   []string `json:"badv"`
		Source source   `json:"source"`
		Ext    ext      `json:"ext"`
	}
	imp struct {
		ID          string      `json:"id"`
		TagID       string      `json:"tagid"`
		Secure      int         `json:"secure"`
		BidFloor    json.Number `json:"bidfloor"`
		BidFloorCur string      `json:"bidfloorcur"`
		Banner      *banner     `json:"banner,omitempty"`
		Video       *video      `json:"video,omitempty"`
	}
	banner struct {
		W      int      `json:"w"`
		H      int      `json:"h"`
		Format []format `json:"format"`
		Pos    int      `json:"pos"`
		Mimes  []string `json:"mimes"`
	}
	format struct {
		W int `json:"w"`
		H int `json:"h"`
	}
	video struct {
		Mimes []string `json:"mimes"`
		W     int      `json:"w"`
		H     int      `json:"h"`
	}
	site struct {
		ID        string    `json:"id"`
		Domain    string    `json:"domain"`
		Cat       []string  `json:"cat"`
		Page      string    `json:"page"`
		Publisher publisher `json:"publisher"`
	}
	publisher struct {
		ID     string `json:"id"`
		Name   string `json:"name"`
		Domain string `json:"domain"`
	}
	dev struct {
		UA         string `json:"ua"`
		IP         string `json:"ip"`
		Geo        geo    `json:"geo"`
		DeviceType int    `json:"devicetype"`
		OS         string `json:"os"`
		Language   string `json:"language"`
		DNT        int    `json:"dnt"`
		LMT        int    `json:"lmt"`
	}
	geo struct {
		Country string `json:"country"`
		Region  string `json:"region"`
		Type    int    `json:"type"`
	}
	user struct {
		ID       string `json:"id"`
		BuyerUID string `json:"buyeruid,omitempty"`
	}
	regs struct {
		Coppa int     `json:"coppa"`
		Ext   regsExt `json:"ext"`
	}
	regsExt struct {
		GDPR int `json:"gdpr"`
	}
	source struct {
		TID string `json:"tid"`
	}
	ext struct {
		SentMs int64 `json:"sent_ms"`
	}
)

// The parts of the personal values of a request that no log may hold (TZ 4,
// I9): device.ip and device.ua. The generator builds them and the search of the
// logs finds them by these same parts.
const (
	// addressNet is a documentation network (RFC 5737), so no address of a
	// container is taken for that of a user.
	addressNet = "198.51.100."
	agentHead  = "Mozilla/5.0 ("
	agentTail  = "; lab) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
)

var (
	// UserAddress finds the address of a user in a text.
	UserAddress = regexp.MustCompile(regexp.QuoteMeta(addressNet) + `[0-9]{1,3}`)
	// UserAgent finds the full User-Agent of a user in a text.
	UserAgent = regexp.MustCompile(regexp.QuoteMeta(agentHead) + `[A-Za-z0-9 ._-]{1,40}` + regexp.QuoteMeta(agentTail))
)

// device chooses the OS and the language of a user.
func device(code int, r *rng.R) (os, language string) {
	list := choices.OSByDevice[code]
	if list == nil {
		list = choices.OSOther
	}
	return list[r.IntN(len(list))], choices.Languages[r.IntN(len(choices.Languages))]
}

func request(m *market.Model, x settings.Exchange, e *Entry, v market.Visit, r *rng.R, floor string, tmax int) *bidRequest {
	domain := m.DomainName(e.Domain)
	publisherID := "p" + strconv.Itoa(m.Publisher(e.Domain))
	size := m.Size(e.Size)
	first := imp{
		ID: ImpID, TagID: "slot-" + strconv.Itoa(1+r.IntN(5)), Secure: 1,
		BidFloor: json.Number(floor), BidFloorCur: x.Currency,
	}
	if e.Banner {
		first.Banner = &banner{
			W: size.Width, H: size.Height, Format: []format{{size.Width, size.Height}},
			Pos: 1, Mimes: []string{"image/jpeg", "image/png"},
		}
	} else {
		first.Video = &video{Mimes: []string{"video/mp4"}, W: 640, H: 360}
	}
	q := &bidRequest{
		ID: idSlot, At: int(e.AuctionType), Tmax: tmax, Cur: []string{x.Currency}, Imp: []imp{first},
		Site: site{
			ID: "s" + strconv.Itoa(int(e.Domain)), Domain: domain,
			Cat:       []string{market.CategoryName(m.DomainCategory(e.Domain))},
			Page:      "https://" + domain + "/article-" + strconv.Itoa(r.IntN(100000)) + ".html",
			Publisher: publisher{ID: publisherID, Name: "Publisher " + publisherID, Domain: domain},
		},
		Device: dev{
			UA:         agentHead + v.OS + agentTail,
			IP:         addressNet + strconv.Itoa(1+r.IntN(254)),
			Geo:        geo{Country: "RUS", Region: market.RegionName(e.Region), Type: 2},
			DeviceType: int(e.Device), OS: v.OS, Language: v.Language,
		},
		User:   user{ID: "exch-user-" + strconv.Itoa(int(e.User))},
		Bcat:   []string{"IAB25", "IAB26", market.AdvertiserCategory(int(e.BlockedCategory))},
		Badv:   []string{blockedDomain, market.AdvertiserDomain(e.BlockedAdvertiser)},
		Source: source{TID: idSlot},
		Ext:    ext{SentMs: timeSlot},
	}
	if e.Known {
		q.User.BuyerUID = m.UserID(e.User)
	}
	if !e.Consent {
		// The reasons of TZ 5; a request has one of them.
		switch r.IntN(4) {
		case 0:
			q.Device.LMT = 1
		case 1:
			q.Device.DNT = 1
		case 2:
			q.Regs.Coppa = 1
		default:
			q.Regs.Ext.GDPR = 1
		}
	}
	return q
}
