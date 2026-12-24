// Package model is what the engine asks about the chances of a show (TZ 6.1,
// 6.8). Real models come with trainer; until then Stub answers with averages.
package model

import (
	"math"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/services/bidder/internal/openrtb"
)

// Input is one candidate of one impression. It is reused by the caller: a model
// must not keep it or change what it points to.
type Input struct {
	Request  *openrtb.Request
	Imp      *openrtb.Imp
	Campaign *dspv1.Campaign
	Creative *dspv1.Creative
	Segments []uint32  // of the user
	Time     time.Time // business time
}

// Estimate of the chances: of a click after a show and of a conversion after a
// click.
type Estimate struct{ PCTR, PCVR float64 }

// Win holds the parameters of P(win | b) = 1 / (1 + exp(-(Alpha + Beta*ln b))),
// with the price b of one show in micro-units (TZ 6.1).
type Win struct{ Alpha, Beta float64 }

// Model is safe for concurrent use.
type Model interface {
	// Version of the model, 0 without one.
	Version() uint32
	// Light is the cheap estimate made for every candidate. It always answers.
	Light(in *Input) Estimate
	// Exact is made for the best candidates. ok is false without a model for
	// it: the engine then keeps the light estimate.
	Exact(in *Input) (e Estimate, ok bool)
	// Win returns the parameters of an exchange and a banner size.
	Win(exchange uint16, size openrtb.Size) Win
}

// The numbers of the stub. The chances are base_ctr and base_cvr of
// configs/traffic.yaml.
const (
	stubPCTR = 0.005
	stubPCVR = 0.02

	// The best foreign bid of the market is lognormal (competitor_cpm of
	// configs/traffic.yaml): median 35 per thousand shows, that is 35 000
	// micro-units for one, sigma 0.7, and every domain has its own median with
	// a sigma of 0.3.
	stubRivalMedianMicros = 35_000
	stubRivalSigma        = 0.7
	stubRivalDomainSigma  = 0.3

	// The logistic curve closest to the normal one is Phi(x) ~ logistic(1.702 x).
	logisticToNormal = 1.702
)

// We win when the foreign bid is below b:
//
//	P = Phi((ln b - ln median) / s), s = sqrt(sigma^2 + domainSigma^2) = 0.76
//	  ~ logistic(Beta*ln b + Alpha), Beta = 1.702 / s = 2.23,
//	                                 Alpha = -Beta * ln median = -23.4
var stubWin = func() Win {
	beta := logisticToNormal / math.Hypot(stubRivalSigma, stubRivalDomainSigma)
	return Win{Alpha: -beta * math.Log(stubRivalMedianMicros), Beta: beta}
}()

// Stub gives the same answer for everything.
type Stub struct{}

// Version implements Model.
func (Stub) Version() uint32 { return 0 }

// Light implements Model.
func (Stub) Light(*Input) Estimate { return Estimate{PCTR: stubPCTR, PCVR: stubPCVR} }

// Exact implements Model.
func (s Stub) Exact(in *Input) (Estimate, bool) { return s.Light(in), true }

// Win implements Model.
func (Stub) Win(uint16, openrtb.Size) Win { return stubWin }
