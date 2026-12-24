package settings

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

var (
	scenarioKeys = []string{
		"warmup", "duration", "load", "budgets", "faults", "verify", "limits", "control",
		"active_campaigns", "time_scale",
	}
	verifyChecks = []string{
		"latency", "valid", "events", "budget", "over", "frequency", "pause", "pacing", "model", "billing",
	}
)

// SizeOf reads a key of traffic.sizes, "300x250".
func SizeOf(key string) (width, height int, err error) {
	w, h, _ := strings.Cut(key, "x")
	width, errW := strconv.Atoi(w)
	height, errH := strconv.Atoi(h)
	if errW != nil || errH != nil || width <= 0 || height <= 0 || width > math.MaxUint16 || height > math.MaxUint16 {
		return 0, 0, errors.New("want a size like 300x250")
	}
	return width, height, nil
}

// problems keeps the first failed condition.
type problems struct{ err error }

func (p *problems) want(ok bool, key, what string) {
	if !ok && p.err == nil {
		p.err = fmt.Errorf("%s: want %s", key, what)
	}
}

func (p *problems) share(v float64, key string) { p.want(v >= 0 && v <= 1, key, "a share from 0 to 1") }

func (p *problems) positive(v float64, key string) { p.want(v > 0, key, "a number above zero") }

func (p *problems) notNegative(v float64, key string) { p.want(v >= 0, key, "a number not below zero") }

func (p *problems) count(v, limit int, key string) {
	p.want(v > 0 && v <= limit, key, "a number from 1 to "+strconv.Itoa(limit))
}

func checkDistribution[K comparable](p *problems, d map[K]float64, key string) {
	sum := 0.0
	for _, v := range d {
		p.share(v, key)
		sum += v
	}
	p.want(math.Abs(sum-1) < 1e-6, key, "shares that add up to 1")
}

func checkTraffic(t *Traffic) error {
	var p problems
	p.count(t.Users, 20_000_000, "users")
	p.count(t.Domains, 1_000_000, "domains")
	p.count(t.Publishers, 1_000_000, "publishers")
	p.count(t.Categories, 26*13, "categories")
	p.count(t.Regions, math.MaxUint16, "regions")
	p.notNegative(t.UserActivitySigma, "user_activity_sigma")
	p.share(t.UserKnownShare, "user_known_share")
	p.share(t.ConsentShare, "consent_share")
	p.share(t.UnsuitableShare, "unsuitable_share")
	p.share(t.RenderShare, "render_share")
	p.notNegative(t.Zipf.Domains, "zipf.domains")
	p.notNegative(t.Zipf.Regions, "zipf.regions")
	p.want(len(t.Sizes) <= 100, "sizes", "up to 100 sizes")
	for key := range t.Sizes {
		_, _, err := SizeOf(key)
		p.want(err == nil, "sizes."+key, "a size like 300x250")
	}
	checkDistribution(&p, t.Sizes, "sizes")
	for code := range t.DeviceTypes {
		p.want(code >= 1 && code <= 7, "device_types."+strconv.Itoa(code), "an OpenRTB device type from 1 to 7")
	}
	checkDistribution(&p, t.DeviceTypes, "device_types")
	for code := range t.AuctionType {
		p.want(code == 1 || code == 2, "auction_type."+strconv.Itoa(code), "1 or 2")
	}
	checkDistribution(&p, t.AuctionType, "auction_type")
	for _, d := range []struct {
		v   Lognormal
		key string
	}{
		{t.FloorCPM, "floor_cpm"},
		{Lognormal{t.CompetitorCPM.Median, t.CompetitorCPM.Sigma}, "competitor_cpm"},
		{t.CampaignValueCPM, "campaign_value_cpm"},
		{t.RenderDelayMs, "render_delay_ms"},
		{t.ClickDelayMs, "click_delay_ms"},
	} {
		p.positive(d.v.Median, d.key+".median")
		p.notNegative(d.v.Sigma, d.key+".sigma")
	}
	p.notNegative(t.CompetitorCPM.DomainSigma, "competitor_cpm.domain_sigma")
	p.notNegative(t.ConvDelayMin, "conv_delay_business_min")
	p.want(t.BaseCTR > 0 && t.BaseCTR < 1, "base_ctr", "a probability between 0 and 1")
	p.want(t.BaseCVR > 0 && t.BaseCVR <= 1, "base_cvr", "a probability above 0")
	e := t.CTREffects
	names := []string{"domain", "campaign", "campaign_category", "device", "size", "region", "hour_of_day"}
	for i, v := range []float64{e.Domain, e.Campaign, e.CampaignCategory, e.Device, e.Size, e.Region, e.HourOfDay} {
		p.notNegative(v, "ctr_effects."+names[i])
	}
	p.notNegative(t.HiddenNoise, "hidden_noise")
	sum := 0.0
	for _, v := range t.DayCurve {
		p.share(v, "day_curve")
		sum += v
	}
	p.want(math.Abs(sum-1) < 1e-6, "day_curve", "shares that add up to 1")
	return p.err
}

func checkExchanges(list []Exchange) error {
	var p problems
	ids, names := map[uint32]bool{}, map[string]bool{}
	enabled := 0
	for i, e := range list {
		key := "exchanges[" + strconv.Itoa(i) + "]."
		p.want(e.ID > 0 && !ids[e.ID], key+"id", "a number above zero that is not repeated")
		p.want(e.Name != "" && !names[e.Name], key+"name", "a name that is not repeated")
		p.want(len(e.Currency) == 3, key+"currency", "a three letter code")
		p.want(e.DefaultAuctionType == 1 || e.DefaultAuctionType == 2, key+"default_auction_type", "1 or 2")
		p.want(e.QPSLimit >= 0, key+"qps_limit", "a number not below zero")
		ids[e.ID], names[e.Name] = true, true
		if e.Enabled {
			enabled++
		}
	}
	p.want(enabled > 0, "exchanges", "at least one enabled exchange")
	return p.err
}

func checkScenario(name string, s *Scenario) error {
	var p problems
	k := func(key string) string { return name + "." + key }
	l := &s.Load
	p.want(slices.Contains([]string{"const", "step", "spike", "day"}, l.Shape), k("load.shape"), "const, step, spike or day")
	// Each shape has its own keys: a missing one and a foreign one are errors.
	uses := func(key string, set bool, shapes ...string) {
		if slices.Contains(shapes, l.Shape) {
			p.want(set, k(key), "a value: load.shape "+l.Shape+" needs it")
		} else {
			p.want(!set, k(key), "no such key with load.shape "+l.Shape)
		}
	}
	uses("load.rps", l.RPS > 0, "const", "spike", "day")
	uses("load.start_rps", l.StartRPS > 0, "step")
	uses("load.step_rps", l.StepRPS > 0, "step")
	uses("load.step_duration", l.StepDuration > 0, "step")
	uses("load.stop_when", l.StopWhen != nil, "step")
	uses("load.spike_factor", l.SpikeFactor > 0, "spike")
	uses("load.spike_at", l.SpikeAt > 0, "spike")
	uses("load.spike_duration", l.SpikeFor > 0, "spike")
	uses("duration", s.Duration > 0, "const", "spike", "day")
	if l.StopWhen != nil {
		p.share(l.StopWhen.TimeoutShare, k("load.stop_when.timeout_share"))
		p.positive(l.StopWhen.P99Ms, k("load.stop_when.p99_ms"))
	}
	p.want(s.Budgets.DemandFactor >= 0, k("budgets.demand_factor"), "a number not below zero")
	p.want(s.Budgets.Pacing == "asap" || s.Budgets.Pacing == "even", k("budgets.pacing"), "asap or even")
	f := s.Faults
	p.share(f.DupShare, k("faults.dup_share"))
	p.share(f.LateShare, k("faults.late_share"))
	p.share(f.LostShare, k("faults.lost_share"))
	p.share(f.ForgedShare, k("faults.forged_share"))
	p.share(f.OverpriceShare, k("faults.overprice_share"))
	for i, a := range f.Actions {
		key := k("faults.actions[" + strconv.Itoa(i) + "].")
		p.want(a.Action == "kill" || a.Action == "pause" || a.Action == "netem", key+"action", "kill, pause or netem")
		p.want(a.Target != "", key+"target", "a name")
		p.want(a.Action == "kill" || a.For > 0, key+"for", "a duration")
		p.want(a.DelayMs >= 0, key+"delay_ms", "a number not below zero")
	}
	for _, check := range s.Verify {
		p.want(slices.Contains(verifyChecks, check), k("verify"), "checks of "+strings.Join(verifyChecks, ", ")+", not "+check)
	}
	if c := s.Control; c != nil {
		p.want(c.EditsPerS > 0, k("control.edits_per_s"), "a number above zero")
		p.want(c.Pause.Campaigns > 0, k("control.pause.campaigns"), "a number above zero")
	}
	p.want(s.ActiveCampaigns >= 0, k("active_campaigns"), "a number not below zero")
	p.want(s.TimeScale >= 1, k("time_scale"), "a number from 1")
	return p.err
}
