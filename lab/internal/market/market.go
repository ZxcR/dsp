// Package market is the truth of the laboratory about the market (TZ 7.2): who
// comes, what the others bid and how likely a click is. It works in floating
// point; money leaves it only as whole micro-units.
//
// Everything is a function of the seed and of what is asked, so the calls may
// come in any order and from many goroutines. A Model is not changed after New.
package market

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"

	"dsp-lab/lab/internal/choices"
	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/platform/money"
)

// calibrationDraws is the sample of traffic on which the average CTR is set.
const calibrationDraws = 200_000

// Size is a banner size.
type Size struct{ Width, Height int }

// Attrs are what the true CTR of a request depends on. It holds no pointers.
type Attrs struct {
	Domain uint32 // index, 0 is the most popular
	Region uint16 // index
	Size   uint8  // index for Model.Size
	Device uint8  // OpenRTB device type
}

// Model is one market.
type Model struct {
	t         settings.Traffic
	campaigns int

	sizes    []Size // those of traffic.sizes, then the foreign ones
	own      int    // how many of sizes campaigns may use
	sizeCDF  cdf
	devices  []int
	devCDF   cdf
	auctions cdf // of 1 and 2
	domains  cdf
	regions  cdf
	hours    cdf

	domainEffect []float64
	regionEffect []float64
	sizeEffect   []float64
	devEffect    [8]float64
	hourEffect   [24]float64
	catEffect    [choices.AdvertiserCategories]float64
	competitorMu []float64 // ln of the median of the others, micro-units
	bias         float64
}

// New builds the market of a run with campaigns 1..campaigns: the average of the
// true CTR over traffic and these campaigns equals base_ctr. lab seed, lab run
// and the exchange must give the same number.
func New(t settings.Traffic, campaigns int) (*Model, error) {
	if campaigns <= 0 {
		return nil, errors.New("market: no campaigns")
	}
	m := &Model{t: t, campaigns: campaigns}

	var weights []float64
	for _, key := range slices.Sorted(maps.Keys(t.Sizes)) {
		w, h, err := settings.SizeOf(key)
		if err != nil {
			return nil, fmt.Errorf("market: size %q: %w", key, err)
		}
		m.sizes = append(m.sizes, Size{w, h})
		weights = append(weights, t.Sizes[key])
	}
	m.own, m.sizeCDF = len(m.sizes), newCDF(weights)
	for _, s := range choices.ForeignSizes {
		if size := (Size{s[0], s[1]}); !slices.Contains(m.sizes[:m.own], size) {
			m.sizes = append(m.sizes, size)
		}
	}
	if len(m.sizes) == m.own {
		return nil, errors.New("market: sizes takes every size of unsuitable requests")
	}

	weights = weights[:0]
	m.devices = slices.Sorted(maps.Keys(t.DeviceTypes))
	for _, code := range m.devices {
		weights = append(weights, t.DeviceTypes[code])
	}
	m.devCDF = newCDF(weights)
	m.auctions = newCDF([]float64{t.AuctionType[1], t.AuctionType[2]})
	m.domains = zipf(t.Domains, t.Zipf.Domains)
	m.regions = zipf(t.Regions, t.Zipf.Regions)
	m.hours = newCDF(t.DayCurve[:])

	e := t.CTREffects
	m.domainEffect = make([]float64, t.Domains)
	m.competitorMu = make([]float64, t.Domains)
	for i := range t.Domains {
		m.domainEffect[i] = m.effect(rng.EffectDomain, uint64(i), e.Domain)
		r := rng.New(rng.CompetitorDomain, t.Seed, uint64(i))
		m.competitorMu[i] = math.Log(t.CompetitorCPM.Median*1000) + t.CompetitorCPM.DomainSigma*normal(&r)
	}
	m.regionEffect = make([]float64, t.Regions)
	for i := range m.regionEffect {
		m.regionEffect[i] = m.effect(rng.EffectRegion, uint64(i), e.Region)
	}
	for _, s := range m.sizes {
		m.sizeEffect = append(m.sizeEffect, m.effect(rng.EffectSize, uint64(s.Width)<<32|uint64(s.Height), e.Size))
	}
	for _, code := range m.devices {
		m.devEffect[code] = m.effect(rng.EffectDevice, uint64(code), e.Device)
	}
	for h := range m.hourEffect {
		m.hourEffect[h] = m.effect(rng.EffectHourOfDay, uint64(h), e.HourOfDay)
	}
	for c := range m.catEffect {
		m.catEffect[c] = m.effect(rng.EffectCampaignCategory, uint64(c), e.CampaignCategory)
	}
	m.bias = m.calibrate()
	return m, nil
}

// effect is what one value of a field adds to the logit: a number of the normal
// distribution chosen by the seed, the field and the value (TZ 7.2).
func (m *Model) effect(field rng.Label, value uint64, sigma float64) float64 {
	r := rng.New(field, m.t.Seed, value)
	return sigma * normal(&r)
}

// calibrate finds b0 so that the average of sigmoid(b0 + effects + noise) over a
// sample of traffic, of hours of a day and of campaigns is base_ctr.
func (m *Model) calibrate() float64 {
	sample := make([]float64, calibrationDraws)
	for i := range sample {
		r := rng.New(rng.Calibration, m.t.Seed, uint64(i))
		a := Attrs{
			Domain: uint32(m.domains.pick(uniform(&r))),
			Region: uint16(m.regions.pick(uniform(&r))),
			Size:   uint8(m.sizeCDF.pick(uniform(&r))),
			Device: uint8(m.devices[m.devCDF.pick(uniform(&r))]),
		}
		hour := m.hours.pick(uniform(&r))
		campaign := uint32(1 + r.IntN(m.campaigns))
		sample[i] = m.effects(a, campaign, hour) + m.t.HiddenNoise*normal(&r)
	}
	lo, hi := -40.0, 40.0
	for range 50 {
		mid := (lo + hi) / 2
		sum := 0.0
		for _, x := range sample {
			sum += sigmoid(mid + x)
		}
		if sum/float64(len(sample)) > m.t.BaseCTR {
			hi = mid
		} else {
			lo = mid
		}
	}
	return (lo + hi) / 2
}

func sigmoid(x float64) float64 { return 1 / (1 + math.Exp(-x)) }

func (m *Model) effects(a Attrs, campaign uint32, hour int) float64 {
	return m.domainEffect[a.Domain] + m.regionEffect[a.Region] + m.sizeEffect[a.Size] +
		m.devEffect[a.Device] + m.hourEffect[hour] +
		m.effect(rng.EffectCampaign, uint64(campaign), m.t.CTREffects.Campaign) +
		m.catEffect[m.CampaignCategory(campaign)]
}

// Seed is the seed of the market.
func (m *Model) Seed() uint64 { return m.t.Seed }

// Traffic returns the settings of the market. Do not change them.
func (m *Model) Traffic() settings.Traffic { return m.t }

// Sizes are the sizes campaigns may use. Do not change the slice.
func (m *Model) Sizes() []Size { return m.sizes[:m.own] }

// Size returns the size of an index of Attrs.Size, foreign ones included.
func (m *Model) Size(i uint8) Size { return m.sizes[i] }

// PickSize draws an index of Sizes with the shares of the traffic.
func (m *Model) PickSize(r *rng.R) int { return m.sizeCDF.pick(uniform(r)) }

// PickDomain draws a domain by its popularity.
func (m *Model) PickDomain(r *rng.R) uint32 { return uint32(m.domains.pick(uniform(r))) }

// PickHour draws a business hour of the day with the shares of day_curve.
func (m *Model) PickHour(r *rng.R) int { return m.hours.pick(uniform(r)) }

// DayCurve is the true share of each business hour in the traffic of a day.
func (m *Model) DayCurve() [24]float64 { return m.t.DayCurve }

// DeviceTypes are the codes that the traffic has.
func (m *Model) DeviceTypes() []int { return slices.Clone(m.devices) }

// DomainName is the domain of an index.
func (m *Model) DomainName(i uint32) string { return "d" + strconv.Itoa(int(i)) + ".example" }

// DomainCategory is the index of the category of a domain, for CategoryName.
func (m *Model) DomainCategory(i uint32) int {
	r := rng.New(rng.DomainCategory, m.t.Seed, uint64(i))
	return r.IntN(m.t.Categories)
}

// CategoryName is one of traffic.categories: IAB<group>-<sub>.
func CategoryName(i int) string {
	return "IAB" + strconv.Itoa(i%26+1) + "-" + strconv.Itoa(i/26+1)
}

// Publisher is the number of the publisher of a domain.
func (m *Model) Publisher(domain uint32) int {
	r := rng.New(rng.Publisher, m.t.Seed, uint64(domain))
	return r.IntN(m.t.Publishers)
}

// RegionName is the value of device.geo.region.
func RegionName(i uint16) string { return "R" + strconv.Itoa(int(i)) }

// CampaignCategory is the index of the category of a campaign, from 0: the
// category is AdvertiserCategory of it. It is part of the truth about the CTR.
func (m *Model) CampaignCategory(campaign uint32) int {
	r := rng.New(rng.CampaignCategory, m.t.Seed, uint64(campaign))
	return r.IntN(choices.AdvertiserCategories)
}

// AdvertiserCategory is the IAB name of a category of campaigns.
func AdvertiserCategory(i int) string { return "IAB" + strconv.Itoa(i+1) }

// AdvertiserDomain is the adomain of the creatives of an advertiser.
func AdvertiserDomain(advertiser uint32) string {
	return "adv" + strconv.Itoa(int(advertiser)) + ".example"
}

// CTR is the true probability of a click of the request number seq, shown in the
// business hour of the day (UTC, 0..23) with the campaign. The hidden noise
// belongs to the request: it is the same for every campaign.
func (m *Model) CTR(a Attrs, campaign uint32, hour int, seq uint64) float64 {
	r := rng.New(rng.Noise, m.t.Seed, seq)
	return sigmoid(m.bias + m.effects(a, campaign, hour) + m.t.HiddenNoise*normal(&r))
}

// CVR is the true probability of a conversion after a click. traffic.yaml gives
// no effects for it, so it is base_cvr for everyone.
func (m *Model) CVR() float64 { return m.t.BaseCVR }

// Competitor is the true distribution of the best other bid on a domain: the
// natural logarithm of a price in micro-units is normal(mu, sigma).
func (m *Model) Competitor(domain uint32) (mu, sigma float64) {
	return m.competitorMu[domain], m.t.CompetitorCPM.Sigma
}

// CompetitorBid is the best other bid for the request number seq, micro-units
// for one impression.
func (m *Model) CompetitorBid(domain uint32, seq uint64) (int64, error) {
	mu, sigma := m.Competitor(domain)
	r := rng.New(rng.Competitor, m.t.Seed, seq)
	return toMicros(math.Exp(mu + sigma*normal(&r)))
}

// Floor draws a minimal price: the text of imp.bidfloor, with two decimals, and
// the same price in micro-units by the rule of TZ 5.
func (m *Model) Floor(r *rng.R) (cpm string, micros int64, err error) {
	v := lognormal(r, m.t.FloorCPM.Median, m.t.FloorCPM.Sigma)
	cpm = strconv.FormatFloat(v, 'f', 2, 64)
	micros, err = money.MicrosFromBidFloor(cpm)
	return cpm, micros, err
}
