package market

import (
	"encoding/binary"
	"encoding/hex"

	"dsp-lab/lab/internal/rng"
)

// Visit is who comes with a request.
type Visit struct {
	Attrs
	User        uint32
	Known       bool // the request has user.buyeruid
	Consent     bool // nothing in the request forbids the use of the profile
	OS          string
	Language    string
	AuctionType uint8
}

// Sampler draws visits. It holds the activity of every user, so build it for a
// pool and drop it after.
type Sampler struct {
	m     *Model
	users cdf
}

// Sampler draws the lognormal activity of the users (TZ 7.2).
func (m *Model) Sampler() *Sampler {
	w := make([]float64, m.t.Users)
	for i := range w {
		r := rng.New(rng.Activity, m.t.Seed, uint64(i))
		w[i] = lognormal(&r, 1, m.t.UserActivitySigma)
	}
	return &Sampler{m: m, users: newCDF(w)}
}

// Visit is visit number i. The device, the region, the language, the consent and
// whether the DSP knows the user belong to the user; the domain, the size and
// the type of the auction to the visit. The size is one of Sizes.
func (s *Sampler) Visit(i uint64, device func(code int, r *rng.R) (os, language string)) Visit {
	m := s.m
	r := rng.New(rng.Visit, m.t.Seed, i)
	v := Visit{User: uint32(s.users.pick(uniform(&r)))}
	u := rng.New(rng.User, m.t.Seed, uint64(v.User))
	v.Region = uint16(m.regions.pick(uniform(&u)))
	v.Device = uint8(m.devices[m.devCDF.pick(uniform(&u))])
	v.Known = uniform(&u) < m.t.UserKnownShare
	v.Consent = uniform(&u) < m.t.ConsentShare
	v.OS, v.Language = device(int(v.Device), &u)
	v.Domain = m.PickDomain(&r)
	v.Size = uint8(m.PickSize(&r))
	v.AuctionType = uint8(1 + m.auctions.pick(uniform(&r)))
	return v
}

// ForeignSize draws the size of an unsuitable request.
func (m *Model) ForeignSize(r *rng.R) uint8 { return uint8(m.own + r.IntN(len(m.sizes)-m.own)) }

// Chance is true with the probability p.
func Chance(r *rng.R, p float64) bool { return uniform(r) < p }

// UserID is the 16 bytes of user.buyeruid of a user, in hex.
func (m *Model) UserID(user uint32) string {
	r := rng.New(rng.UserID, m.t.Seed, uint64(user))
	var id [16]byte
	binary.BigEndian.PutUint64(id[:8], r.Uint64())
	binary.BigEndian.PutUint64(id[8:], r.Uint64())
	return hex.EncodeToString(id[:])
}
