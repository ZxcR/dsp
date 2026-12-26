// Package seed is lab seed: the campaigns of the seed imported into control
// and delivered to Kafka (TZ 7.3).
package seed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/lab/internal/campaigns"
	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/settings"
)

// Options of one seed. Zero Campaigns takes the size of the profile; Profiles
// below zero too.
type Options struct {
	ConfigDir, Profile string
	Environ            []string
	Campaigns          int
	Profiles           int
	// Scenario and Sets are those of a run: they give its market, the campaigns
	// that are on and the pacing. Seed, if not 0, replaces traffic.seed.
	Scenario string
	Sets     []string
	Seed     uint64
}

// Result of a seed.
type Result struct {
	// Campaigns are those of the run, 1..len, as they were sent.
	Campaigns []*dspv1.Campaign
	// Off are the campaigns of a larger seed before, sent as inactive.
	Off          int
	Imported     uint32 // written by control: new and changed ones
	LastUpdateID uint64
	Took         time.Duration // of the whole, the delivery included
}

// Run imports all campaigns with budgets that do not limit and returns when
// control has published them.
func Run(ctx context.Context, o Options, api *controlapi.Client, now func() time.Time, log *slog.Logger) (Result, error) {
	var out Result
	began := now()
	if err := api.Ready(); err != nil {
		return out, err
	}
	files, err := settings.Load(o.ConfigDir, o.Profile, o.Environ)
	if err != nil {
		return out, err
	}
	sets := slices.Clone(o.Sets)
	if o.Seed != 0 {
		sets = append(sets, "market.seed="+strconv.FormatUint(o.Seed, 10))
	}
	run, err := files.Resolve(o.Scenario, sets)
	if err != nil {
		return out, err
	}
	sizes := run.Keys.Seed
	if sizes == nil {
		return out, errors.New("seed.advertisers: missing key: the sizes come from a profile, set DSP_PROFILE")
	}
	count, profiles := o.Campaigns, o.Profiles
	if count == 0 {
		count = sizes.Campaigns
	}
	if profiles < 0 {
		profiles = sizes.Profiles
	}
	options := campaigns.Options{Pacing: campaigns.PacingAsap}
	if s := run.Scenario; s != nil {
		options.Active = s.ActiveCampaigns
		if s.Budgets.Pacing == "even" {
			options.Pacing = campaigns.PacingEven
		}
		if s.Budgets.DemandFactor > 0 {
			log.Warn("budgets.demand_factor is skipped at stage 2: budgets do not limit",
				"demand_factor", s.Budgets.DemandFactor)
		}
	}
	generate := func(n int, o campaigns.Options) ([]*dspv1.Campaign, error) {
		m, err := market.New(run.Traffic, n)
		if err != nil {
			return nil, err
		}
		set, err := campaigns.Generate(m, run.Exchanges, n, sizes.Advertisers, run.Keys.GlobalMaxBidMicros)
		if err != nil {
			return nil, err
		}
		return set.Messages(o)
	}
	if out.Campaigns, err = generate(count, options); err != nil {
		return out, err
	}

	// The exchange knows campaigns 1..count only, and there is no deletion: the
	// campaigns of a larger seed before are turned off.
	highest, err := highestCampaign(ctx, api, count)
	if err != nil {
		return out, err
	}
	send := out.Campaigns
	if highest > count {
		all, err := generate(highest, campaigns.Options{Pacing: options.Pacing})
		if err != nil {
			return out, err
		}
		for _, c := range all[count:] {
			c.Active = false
		}
		send, out.Off = append(slices.Clip(send), all[count:]...), highest-count
		log.Warn("control holds campaigns of a larger seed: they are sent as inactive", "campaigns", out.Off)
	}

	summary, err := api.ImportCampaigns(ctx, send)
	if err != nil {
		return out, err
	}
	out.Imported, out.LastUpdateID = summary.GetImported(), summary.GetLastUpdateId()
	log.Info("campaigns imported, waiting for Kafka", "imported", out.Imported, "last_update_id", out.LastUpdateID)
	if err := api.WaitPublished(ctx, out.LastUpdateID); err != nil {
		return out, err
	}
	out.Took = now().Sub(began)
	active := options.Active
	if active == 0 {
		active = count
	}
	log.Info("campaigns are in Kafka", "campaigns", count, "active", active, "imported", out.Imported,
		"seed", run.Traffic.Seed, "took", out.Took.Round(time.Millisecond).String())
	log.Info("segments, frequency caps and profiles are not created at stage 2", "profiles_skipped", profiles)
	return out, nil
}

// highestCampaign is count, or the highest number of a campaign of control above
// it. The numbers of lab are 1..N without gaps, so a few reads find it.
func highestCampaign(ctx context.Context, api *controlapi.Client, count int) (int, error) {
	there := func(id int) (bool, error) {
		_, err := api.Campaign(ctx, uint32(id))
		if controlapi.Status(err) == http.StatusNotFound {
			return false, nil
		}
		return err == nil, err
	}
	found, missing := count, 0
	for step := 1; missing == 0; step *= 2 {
		id := count + step
		if id > math.MaxInt32 {
			return 0, fmt.Errorf("control holds campaigns up to number %d", found)
		}
		ok, err := there(id)
		if err != nil {
			return 0, err
		}
		if ok {
			found = id
		} else {
			missing = id
		}
	}
	for missing-found > 1 {
		middle := found + (missing-found)/2
		ok, err := there(middle)
		if err != nil {
			return 0, err
		}
		if ok {
			found = middle
		} else {
			missing = middle
		}
	}
	return found, nil
}
