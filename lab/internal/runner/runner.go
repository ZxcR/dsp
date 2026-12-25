// Package runner is lab run and lab ab (TZ 7.3, 7.5): it brings the stand to
// the conditions of a scenario, gives the load through lab exchange and decides
// whether the measurement counts.
package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/settings"
)

// SeedService is the one-off service of lab seed, the only writer of snapshots
// at stage 1 (decision 011, interpretation 3).
const SeedService = "lab-seed"

const (
	// startLead is how far in the future the business clock of the services
	// begins: the restart, the control calculation and the preparation of the
	// exchange take that long. leadLeft is the least left for the exchange.
	startLead = 30 * time.Second
	leadLeft  = 10 * time.Second
	// poll is how often a run is looked at.
	poll = 500 * time.Millisecond
	// pollFailures in a row end the run.
	pollFailures = 10
	// stopLimit is how long a stopped or an overdue exchange may take to end.
	stopLimit = 2 * time.Minute
	// longest bounds a run whose plan has no end.
	longest = 3 * time.Hour
	// cleanupLimit bounds what is done after the load or an interrupt.
	cleanupLimit = 5 * time.Minute
)

// Thresholds of a valid measurement. All are provisional until the runs of the
// base against the base (decision 011); the measured values are in the record.
const (
	// maxForeign is the time of the cores of bidder and lab taken by others.
	maxForeign = 0.05
	// maxLabBusy is the busiest window of the cores of lab. Above it a goroutine
	// that reads an answer waits for a core, and the exchange takes its own
	// delay for that of the bidder.
	maxLabBusy = 0.75
	busyWindow = 10 * time.Second
	// maxControlDiff of the calculation before and after (decision 011).
	maxControlDiff = 0.05
	// requestSlack of the requests the bidder counted against those sent.
	requestSlack = 0.01
	// maxShed is the share of shed requests of a step that passes
	// (decision 011, interpretation 22).
	maxShed = 0.01
)

// The first business day is 1 January 2030 plus the number of the run times a
// week (TZ 7.3).
var firstDay = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

// Runner holds what all runs share.
type Runner struct {
	Runs      string // the folder runs
	ConfigDir string
	Profile   string
	Environ   []string
	Orch      orch.Orchestrator
	Host      host.Host
	Control   func(ctx context.Context, cores []int) (float64, error)
	Now       func() time.Time
	HTTP      *http.Client
	Exchange  string // the admin address of lab exchange
	Bidder    string // the admin address of the bidder
	Log       *slog.Logger
}

// Options of one run.
type Options struct {
	Scenario      string
	RPS           int
	Duration      string
	Seed          uint64 // 0: that of traffic.yaml
	Set           []string
	Variant       Variant
	AllowUnpinned bool
	second        bool // of a pair of lab ab
}

// plan is a checked request for a run.
type plan struct {
	Options
	files    *settings.Files
	settings *settings.Run
	sets     []string
	seed     uint64
}

// prepare checks everything that can be checked before the stand is touched.
func (r *Runner) prepare(o Options) (plan, error) {
	p := plan{Options: o}
	files, err := settings.Load(r.ConfigDir, r.Profile, r.Environ)
	if err != nil {
		return p, err
	}
	p.files = files
	if o.RPS != 0 {
		p.sets = append(p.sets, "load.rps="+strconv.Itoa(o.RPS))
	}
	if o.Duration != "" {
		p.sets = append(p.sets, "duration="+o.Duration)
	}
	p.sets = append(append(p.sets, o.Set...), o.Variant.Sets...)
	sets := slices.Clone(p.sets)
	if o.Seed != 0 {
		sets = append(sets, "market.seed="+strconv.FormatUint(o.Seed, 10))
	}
	if o.Scenario == "" {
		return p, errors.New("want a scenario")
	}
	if p.settings, err = files.Resolve(o.Scenario, sets); err != nil {
		return p, err
	}
	if p.settings.Keys.Seed == nil {
		return p, errors.New("the number of campaigns comes from a profile: set DSP_PROFILE")
	}
	p.seed = p.settings.Traffic.Seed
	for _, set := range p.sets {
		key, _, _ := strings.Cut(set, "=")
		if _, ok := p.settings.Services[key]; ok && !files.Knows(key) && !slices.Contains(envOnly, key) {
			return p, fmt.Errorf("--set %s: unknown key", key)
		}
	}
	return p, nil
}

// envOnly are the keys of a service that are in no file of configs/.
var envOnly = []string{"bidder.debug_delay_ms", "bidder.debug_delay_share"}

// ownerOf is the service that reads a section at stage 1. The shared sections
// are read by the bidder; their other readers come with later stages.
func ownerOf(key string) string {
	section, _, _ := strings.Cut(key, ".")
	switch section {
	case "tracker", "analytics", "billing":
		return section
	}
	return "bidder"
}

// Lock takes the folder of runs for one lab run or lab ab.
func (r *Runner) Lock() (func(), error) {
	if err := os.MkdirAll(r.Runs, 0o755); err != nil {
		return nil, fmt.Errorf("folder of runs: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(r.Runs, ".lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("folder of runs: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another lab run or lab ab works in %s: %w", r.Runs, err)
	}
	return func() { _ = f.Close() }, nil
}

// number is one above the largest of the folders and of truth.auctions: a
// deleted folder must not repeat a business day.
func (r *Runner) number(ctx context.Context, x exchangeClient) (uint64, error) {
	last, err := x.lastRun(ctx)
	if err != nil {
		return 0, fmt.Errorf("the last run of truth.auctions: %w", err)
	}
	entries, err := os.ReadDir(r.Runs)
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		if n, err := strconv.ParseUint(e.Name(), 10, 64); err == nil {
			last = max(last, n)
		}
	}
	return last + 1, nil
}

// replacedFile names the services that run with replacements, with what they
// ran before. It outlives a killed lab run.
const replacedFile = ".replaced.json"

// restore brings the services of an earlier run back to their settings.
func (r *Runner) restore(ctx context.Context) error {
	path := filepath.Join(r.Runs, replacedFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	var services []orch.Service
	if err == nil {
		err = json.Unmarshal(data, &services)
	}
	if err == nil {
		err = r.Orch.Restart(ctx, services)
	}
	if err != nil {
		return fmt.Errorf("return the services to their settings: %w", err)
	}
	return os.Remove(path)
}

// Run does one run. The caller holds Lock. The record is nil if the run did not
// begin; an error with a record means that the stand could not do the run or
// could not be brought back.
func (r *Runner) Run(ctx context.Context, o Options) (*record.Record, error) {
	p, err := r.prepare(o)
	if err != nil {
		return nil, err
	}
	// Before anything else: what a killed lab run left may keep the exchange
	// from answering.
	if err := r.restore(ctx); err != nil {
		return nil, err
	}
	x := exchangeClient{web{r.HTTP}, strings.TrimSuffix(r.Exchange, "/")}
	status, err := x.status(ctx)
	if err != nil {
		return nil, fmt.Errorf("lab exchange does not answer (make up first): %w", err)
	}
	switch status.State {
	case exchange.StatePreparing, exchange.StateRunning, exchange.StateStopping:
		return nil, fmt.Errorf("lab exchange is busy with run %s", status.RunID)
	}
	n, err := r.number(ctx, x)
	if err != nil {
		return nil, err
	}
	s := p.settings
	rec := &record.Record{
		RunID: strconv.FormatUint(n, 10), Run: n, Scenario: o.Scenario, Seed: p.seed,
		Shape: s.Scenario.Load.Shape, RPS: max(s.Scenario.Load.RPS, s.Scenario.Load.StartRPS),
		Sets: p.sets, Variant: o.Variant.Names, Verify: s.Scenario.Verify, Limits: limitsOf(s.Scenario),
		StartedMs: r.Now().UnixMilli(), SettingsHash: r.hash(p), Skipped: skipped(s.Scenario),
	}
	if err := os.Mkdir(filepath.Join(r.Runs, rec.RunID), 0o755); err != nil {
		return nil, fmt.Errorf("folder of the run: %w", err)
	}
	run := &session{Runner: r, plan: p, rec: rec, x: x}
	err = run.do(ctx)

	clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupLimit)
	defer cancel()
	if restored := r.restore(clean); restored != nil {
		rec.Notes = append(rec.Notes, "замены остались в системе: следующий lab run вернёт настройки")
		err = errors.Join(err, restored)
	}
	if ctx.Err() != nil {
		rec.Interrupted = true
	}
	if err != nil {
		rec.Failure(err)
	}
	run.judge()
	if wrote := record.Write(r.Runs, rec); wrote != nil {
		return rec, errors.Join(err, wrote)
	}
	if _, wrote := record.Report(r.Runs, rec); wrote != nil {
		return rec, errors.Join(err, wrote)
	}
	return rec, err
}

func limitsOf(s *settings.Scenario) record.Limits {
	l := record.Limits{
		TimeoutShareMax: s.Limits.TimeoutShareMax, P99MsMax: s.Limits.P99MsMax,
		LateAnswerShareMax: s.Limits.LateAnswerShareMax, RecoverSMax: s.Limits.RecoverSMax,
	}
	return l
}

// skipped is what the scenario asks and stage 1 does not do, beside the checks
// and the faults.
func skipped(s *settings.Scenario) []string {
	var out []string
	if s.Budgets.DemandFactor > 0 {
		out = append(out, fmt.Sprintf("budgets.demand_factor %d: бюджеты не ограничивают (этап 2)", s.Budgets.DemandFactor))
	}
	if s.Control != nil {
		out = append(out, "control: правки и пауза через API (этап 2)")
	}
	return out
}

// hash tells runs with other settings apart. Secrets are in none of its parts.
func (r *Runner) hash(p plan) string {
	h := sha256.New()
	root := os.DirFS(r.ConfigDir)
	names := []string{"default.yaml", "exchanges.yaml", "scenarios.yaml", "traffic.yaml"}
	if r.Profile != "" {
		names = append(names, r.Profile+".yaml")
	}
	for _, name := range names {
		data, _ := fs.ReadFile(root, name) // settings.Load has read them
		_, _ = fmt.Fprintf(h, "%s %d\n%s", name, len(data), data)
	}
	_, _ = fmt.Fprintf(h, "%q %q %v %v", p.Scenario, p.sets, p.Variant.Env, p.Variant.Images)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// services are the restarts of a run: what each service gets and what brings it
// back. replaced is empty if a run changes nothing but the variables of the lab.
func (p *plan) services(running []orch.Container, lab map[string]string) (restart, replaced []orch.Service, err error) {
	env := map[string]map[string]string{"bidder": maps.Clone(lab)}
	changed := map[string]bool{}
	for key, value := range p.settings.Services {
		service := ownerOf(key)
		if env[service] == nil {
			env[service] = map[string]string{}
		}
		env[service][settings.EnvName(key)] = value
		changed[service] = true
	}
	for service, vars := range p.Variant.Env {
		if env[service] == nil {
			env[service] = map[string]string{}
		}
		maps.Copy(env[service], vars)
		changed[service] = true
	}
	for service := range p.Variant.Images {
		if env[service] == nil {
			env[service] = map[string]string{}
		}
		changed[service] = true
	}
	for _, name := range slices.Sorted(maps.Keys(env)) {
		image := imageOf(running, name)
		if image == "" {
			return nil, nil, fmt.Errorf("service %s is not running: make up first", name)
		}
		if changed[name] {
			replaced = append(replaced, orch.Service{Name: name, Image: image})
		}
		if v := p.Variant.Images[name]; v != "" {
			image = v
		}
		restart = append(restart, orch.Service{Name: name, Image: image, Env: env[name]})
	}
	return restart, replaced, nil
}

func imageOf(list []orch.Container, service string) string {
	for _, c := range list {
		if c.Service == service {
			return c.Image
		}
	}
	return ""
}

// seedArgs are the arguments of lab seed for the run.
func (p *plan) seedArgs() []string {
	args := []string{
		"seed", "--scenario", p.Scenario, "--campaigns", strconv.Itoa(p.settings.Keys.Seed.Campaigns),
		"--seed", strconv.FormatUint(p.seed, 10),
	}
	for _, set := range p.sets {
		args = append(args, "--set", set)
	}
	return args
}

func (p *plan) market() (*market.Model, error) {
	return market.New(p.settings.Traffic, p.settings.Keys.Seed.Campaigns)
}
