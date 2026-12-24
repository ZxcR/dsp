// Package pool is the ready bid requests of a run (TZ 7.1). The bodies lie in
// one block of memory and an entry has no pointers, so the pool costs the
// garbage collector almost nothing. Sending a request copies its body and puts
// the number and the time into slots of a fixed width.
package pool

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unsafe"

	"dsp-lab/lab/internal/choices"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
)

// Slots of a template. The id of the request is also source.tid; the time is
// ext.sent_ms, milliseconds of 13 digits.
const (
	idLen    = 32
	timeLen  = 13
	idSlot   = "00000000000000000000000000000000"
	timeSlot = 1_000_000_000_000
)

// ImpID is imp.id of every request: a request has one impression.
const ImpID = "1"

// blockedDomain is in badv of every request, beside the advertiser of the
// Entry.
const blockedDomain = "blocked.example"

// Entry is what the exchange must know about a request to check the answer and
// to hold the auction. It holds no pointers.
type Entry struct {
	market.Attrs
	User        uint32
	FloorMicros int64
	// BlockedAdvertiser is the advertiser whose domain is in badv.
	BlockedAdvertiser uint32
	// BlockedCategory is the campaign category in bcat, for
	// market.AdvertiserCategory.
	BlockedCategory uint8
	AuctionType     uint8
	Exchange        uint8 // index for Pool.Exchange
	Banner          bool  // false: a video impression
	Suitable        bool  // false: no campaign fits
	Known, Consent  bool

	idAt, tidAt, timeAt uint16
	offset, length      uint32
}

// Pool is read only after Build and safe for many goroutines.
type Pool struct {
	entries   []Entry
	bodies    []byte
	exchanges []settings.Exchange
	prefix    [8]byte
}

// Options of Build. Zero Size means choices.PoolSize.
type Options struct {
	Size        int
	Advertisers int
	TmaxMs      int
	// Run is the number of the run: ids of requests of two runs differ.
	Run uint64
}

// Build makes the pool of the market for the enabled exchanges, in equal parts.
func Build(m *market.Model, exchanges []settings.Exchange, o Options) (*Pool, error) {
	if o.Size == 0 {
		o.Size = choices.PoolSize
	}
	if o.Size < 0 || o.Advertisers <= 0 || o.TmaxMs <= 0 {
		return nil, errors.New("pool: want a size, advertisers and tmax above zero")
	}
	p := &Pool{entries: make([]Entry, o.Size)}
	for _, e := range exchanges {
		if e.Enabled {
			p.exchanges = append(p.exchanges, e)
		}
	}
	if len(p.exchanges) == 0 || len(p.exchanges) > 255 {
		return nil, errors.New("pool: want from 1 to 255 enabled exchanges")
	}
	// The run number is only here: the traffic of a seed does not depend on it.
	// One draw of the stream is different for every run of one seed.
	prefix := rng.New(rng.RequestID, m.Seed(), o.Run)
	binary.BigEndian.PutUint64(p.prefix[:], prefix.Uint64())

	sampler := m.Sampler()
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	quotedID := []byte(`"` + idSlot + `"`)
	timeKey := []byte(`"sent_ms":`)
	for i := range p.entries {
		e := &p.entries[i]
		r := rng.New(rng.Request, m.Seed(), uint64(i))
		v := sampler.Visit(uint64(i), device)
		e.Attrs, e.User, e.Known, e.Consent, e.AuctionType = v.Attrs, v.User, v.Known, v.Consent, v.AuctionType
		e.Exchange = uint8(r.IntN(len(p.exchanges)))
		e.BlockedAdvertiser = uint32(1 + r.IntN(o.Advertisers))
		e.BlockedCategory = uint8(r.IntN(choices.AdvertiserCategories))
		e.Banner, e.Suitable = true, true
		if market.Chance(&r, m.Traffic().UnsuitableShare) {
			e.Suitable = false
			if r.Percent(choices.UnsuitableVideoPercent) {
				e.Banner = false
			} else {
				e.Size = m.ForeignSize(&r)
			}
		}
		floor, micros, err := m.Floor(&r)
		if err != nil {
			return nil, fmt.Errorf("pool: floor: %w", err)
		}
		e.FloorMicros = micros

		body.Reset()
		if err := enc.Encode(request(m, p.exchanges[e.Exchange], e, v, &r, floor, o.TmaxMs)); err != nil {
			return nil, fmt.Errorf("pool: %w", err)
		}
		b := bytes.TrimSuffix(body.Bytes(), []byte{'\n'})
		id := bytes.Index(b, quotedID)
		tid := bytes.LastIndex(b, quotedID)
		sent := bytes.LastIndex(b, timeKey)
		if id < 0 || tid <= id || sent < 0 || len(b) > 1<<16-1 {
			return nil, errors.New("pool: a request without its slots or above 64 KB")
		}
		e.offset, e.length = uint32(len(p.bodies)), uint32(len(b))
		e.idAt, e.tidAt = uint16(id+1), uint16(tid+1)
		e.timeAt = uint16(sent + len(timeKey))
		if i == 0 {
			// One block without growth: the first body tells the size.
			p.bodies = make([]byte, 0, o.Size*(len(b)+len(b)/16))
		}
		p.bodies = append(p.bodies, b...)
	}
	return p, nil
}

// Len is the number of requests.
func (p *Pool) Len() int { return len(p.entries) }

// Index is the request of the pool that is sent under the number seq.
func (p *Pool) Index(seq uint64) int { return int(seq % uint64(len(p.entries))) }

// Entry returns request i. Do not change it.
func (p *Pool) Entry(i int) *Entry { return &p.entries[i] }

// Badv is badv of request i.
func (p *Pool) Badv(i int) []string {
	return []string{blockedDomain, market.AdvertiserDomain(p.entries[i].BlockedAdvertiser)}
}

// Exchange is where request i is sent: POST /openrtb/<Name>.
func (p *Pool) Exchange(i int) *settings.Exchange { return &p.exchanges[p.entries[i].Exchange] }

// Append writes to dst the body of request i sent under the number seq at
// sentMs, a time in milliseconds of 13 digits. It does not allocate if dst has
// room.
func (p *Pool) Append(dst []byte, i int, seq uint64, sentMs int64) []byte {
	e := &p.entries[i]
	n := len(dst)
	dst = append(dst, p.bodies[e.offset:e.offset+e.length]...)
	body := dst[n:]
	p.putID(body[e.idAt:][:idLen], seq)
	p.putID(body[e.tidAt:][:idLen], seq)
	if sentMs >= timeSlot && sentMs < 10*timeSlot {
		strconv.AppendInt(body[e.timeAt:e.timeAt:e.timeAt+timeLen], sentMs, 10)
	}
	return dst
}

// RequestID is id of the request number seq: the answer must repeat it. It
// differs for every number and every run.
func (p *Pool) RequestID(seq uint64) string {
	var id [idLen]byte
	p.putID(id[:], seq)
	return string(id[:])
}

func (p *Pool) putID(dst []byte, seq uint64) {
	var raw [16]byte
	copy(raw[:8], p.prefix[:])
	for i := range 8 {
		raw[15-i] = byte(seq >> (8 * i))
	}
	hex.Encode(dst, raw[:])
}

// MemoryBytes is the memory the pool holds.
func (p *Pool) MemoryBytes() int {
	return cap(p.bodies) + cap(p.entries)*int(unsafe.Sizeof(Entry{}))
}
