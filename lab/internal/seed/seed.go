// Package seed is lab seed: the campaigns of the seed as a snapshot file
// (TZ 7.3, stage 1).
package seed

import (
	"errors"
	"fmt"
	"log/slog"

	"dsp-lab/lab/internal/campaigns"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/snapfile"
)

// Options of one seed. Zero Campaigns and negative Profiles take the sizes of
// the profile.
type Options struct {
	ConfigDir, Profile string
	Environ            []string
	FilesDir           string
	Campaigns          int
	Profiles           int
	NowMs              int64
}

// Run writes the snapshot of all campaigns with budgets that do not limit.
func Run(o Options, log *slog.Logger) error {
	if o.FilesDir == "" {
		return errors.New("DSP_LAB_FILES_DIR is not set")
	}
	files, err := settings.Load(o.ConfigDir, o.Profile, o.Environ)
	if err != nil {
		return err
	}
	run, err := files.Resolve("", nil)
	if err != nil {
		return err
	}
	sizes := run.Keys.Seed
	if sizes == nil {
		return errors.New("seed.advertisers: missing key: the sizes come from a profile, set DSP_PROFILE")
	}
	count, profiles := o.Campaigns, o.Profiles
	if count == 0 {
		count = sizes.Campaigns
	}
	if profiles < 0 {
		profiles = sizes.Profiles
	}
	m, err := market.New(run.Traffic, count)
	if err != nil {
		return err
	}
	set, err := campaigns.Generate(m, run.Exchanges, count, sizes.Advertisers, run.Keys.GlobalMaxBidMicros)
	if err != nil {
		return err
	}
	snap, err := set.Snapshot(campaigns.SnapshotOptions{CreatedMs: o.NowMs, Pacing: campaigns.PacingAsap})
	if err != nil {
		return err
	}
	p, err := snapfile.Publish(o.FilesDir, snap)
	if err != nil {
		return fmt.Errorf("write the snapshot: %w", err)
	}
	log.Info("snapshot written", "snapshot_version", p.Version, "path", p.Path, "size", p.Size,
		"campaigns", count, "advertisers", set.Advertisers, "seed", run.Traffic.Seed)
	log.Info("segments, frequency caps and profiles are not created at stage 1", "profiles_skipped", profiles)
	return nil
}
