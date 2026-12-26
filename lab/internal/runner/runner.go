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

	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/seed"
	"dsp-lab/lab/internal/settings"
)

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
	longest = settings.LongestOpenRun
	// cleanupLimit bounds what is done after the load or an interrupt.
	cleanupLimit = 5 * time.Minute
)

// Thresholds of a valid measurement. All are provisional until the runs of the
// base against the base (decision 011); the measured values are in the record.
// Those of interference during the load are in record (record.LabWindow and
// next to it): lab compare needs them too.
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
	// requestsPerSwapPage: more swapped pages of bidder and lab than one for so
	// many requests of the measurement spoil it (decision 011, 10).
	requestsPerSwapPage = 1000
	// requestSlack of the requests the bidder counted against those sent.
	requestSlack = 0.01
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
	Control   func(ctx context.Context, cores []int) (host.Speed, error)
	Now       func() time.Time
	HTTP      *http.Client
	Exchange  string // the admin address of lab exchange
	Bidder    string // the admin address of the bidder
	Log       *slog.Logger

	// API is control: the import of the campaigns, the edits and the pause.
	API *controlapi.Client
	// Confine keeps lab run off the cores of bidder and lab during the load;
	// CPUTime is its processor time. nil: not done.
	Confine func(avoid []int) (restore func(), err error)
	CPUTime func() (time.Duration, error)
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
	if r.API == nil {
		return p, errors.New("control is not set up")
	}
	if err := r.API.Ready(); err != nil {
		return p, err
	}
	if err := pauseFits(p.settings.Scenario); err != nil {
		return p, err
	}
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

// pauseFits: no request is sent later than the limit after the pause unless
// control.pause.at plus limits.pause_s_max is below the duration; the check of
// the pause would fail for certain.
func pauseFits(s *settings.Scenario) error {
	if s.Control == nil || s.Control.Pause.Campaigns <= 0 {
		return nil
	}
	at, length, limit := time.Duration(s.Control.Pause.At), time.Duration(s.Duration), time.Duration(0)
	if v := s.Limits.PauseSMax; v != nil {
		limit = time.Duration(*v * float64(time.Second))
	}
	if at+limit >= length {
		return fmt.Errorf("control.pause.at %v plus limits.pause_s_max %v is not before the end of the measurement %v",
			at, limit, length)
	}
	return nil
}

// ownersOf are the services that read a section at stage 2. snapshot is shared
// by control and bidder; the other shared sections are read by the bidder, their
// other readers come with later stages.
func ownersOf(key string) []string {
	section, _, _ := strings.Cut(key, ".")
	switch section {
	case "snapshot":
		return []string{"bidder", "control"}
	case "tracker", "analytics", "billing":
		return []string{section}
	}
	return []string{"bidder"}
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

type replacements struct {
	Run      string            `json:"run"` // the mark of the containers
	Services []replacedService `json:"services"`
}

type replacedService struct {
	Name   string `json:"name"`
	Before string `json:"before_image"`
	// BeforeID is what Before named then.
	BeforeID string `json:"before_image_id"`
	Applied  string `json:"variant_image"` // Before if only variables differ
}

// restore brings the services of an earlier run back to their settings. Only a
// container that the run itself made is touched: it has the mark of the run and
// the image of the variant. One made since, by a deployment for example, is
// left alone, and said tells about it.
func (r *Runner) restore(ctx context.Context) (said string, err error) {
	path := filepath.Join(r.Runs, replacedFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	var file replacements
	if err == nil {
		err = json.Unmarshal(data, &file)
	}
	var running []orch.Container
	if err == nil {
		running, err = r.stand().Containers(ctx)
	}
	var back []orch.Service
	var others []string
	if err == nil {
		for _, s := range file.Services {
			i := slices.IndexFunc(running, func(c orch.Container) bool { return c.Service == s.Name })
			// A service that does not run at all was not replaced by anyone.
			if i >= 0 && (running[i].Mark != file.Run || running[i].Image != s.Applied) {
				others = append(others, s.Name)
				continue
			}
			image := s.Before
			if id, err := r.stand().ImageID(ctx, s.Before); s.BeforeID != "" && (err != nil || id != s.BeforeID) {
				image = s.BeforeID
			}
			if _, gone := r.stand().ImageID(ctx, image); gone != nil {
				return "", fmt.Errorf("return the services to their settings: the image %s that %s ran before run %s "+
					"cannot be found: deploy the service anew (make deploy SVC=%s) or, if it already is as it "+
					"should be, delete %s: %w", image, s.Name, file.Run, s.Name, path, gone)
			}
			back = append(back, orch.Service{Name: s.Name, Image: image})
		}
		if len(back) > 0 {
			err = r.stand().Restart(ctx, back)
		}
	}
	if err != nil {
		return "", fmt.Errorf("return the services to their settings: %w", err)
	}
	if len(others) > 0 {
		said = fmt.Sprintf("замены прогона %s не откатывались: %s уже не в том виде, в каком их оставил прогон (новая выкладка?)",
			file.Run, strings.Join(others, ", "))
		r.Log.Warn(said)
	}
	return said, os.Remove(path)
}

// Limits of one call of the Orchestrator: a command that hangs must not hold
// lab run, after Ctrl-C too.
const (
	listLimit    = time.Minute
	restartLimit = 5 * time.Minute // "up --wait" itself waits 3 minutes
	onceLimit    = 5 * time.Minute
	logsLimit    = 2 * time.Minute
)

// bounded gives each call of the Orchestrator its limit.
type bounded struct{ of orch.Orchestrator }

func (r *Runner) stand() orch.Orchestrator { return bounded{r.Orch} }

func (b bounded) Containers(ctx context.Context) ([]orch.Container, error) {
	ctx, cancel := context.WithTimeout(ctx, listLimit)
	defer cancel()
	return b.of.Containers(ctx)
}

func (b bounded) ImageID(ctx context.Context, ref string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, listLimit)
	defer cancel()
	return b.of.ImageID(ctx, ref)
}

func (b bounded) Restart(ctx context.Context, services []orch.Service) error {
	ctx, cancel := context.WithTimeout(ctx, restartLimit)
	defer cancel()
	return b.of.Restart(ctx, services)
}

func (b bounded) RunOnce(ctx context.Context, service orch.Service, args []string) error {
	ctx, cancel := context.WithTimeout(ctx, onceLimit)
	defer cancel()
	return b.of.RunOnce(ctx, service, args)
}

func (b bounded) Logs(ctx context.Context, service string, since time.Time) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, logsLimit)
	defer cancel()
	return b.of.Logs(ctx, service, since)
}

// Run does one run. The caller holds Lock. The record is nil if the run did not
// begin; an error with a record means that the stand could not do the run or
// could not be brought back.
func (r *Runner) Run(ctx context.Context, o Options) (*record.Record, error) {
	p, err := r.prepare(o)
	if err != nil {
		return nil, err
	}
	if err := r.images(ctx, o.Variant); err != nil {
		return nil, err
	}
	// Before anything else: what a killed lab run left may keep the exchange
	// from answering.
	said, err := r.restore(ctx)
	if err != nil {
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
		Format: record.Format,
		RunID:  strconv.FormatUint(n, 10), Run: n, Scenario: o.Scenario, Seed: p.seed,
		Shape: s.Scenario.Load.Shape, RPS: max(s.Scenario.Load.RPS, s.Scenario.Load.StartRPS),
		Sets: p.sets, Variant: o.Variant.Names, Verify: s.Scenario.Verify, Limits: limitsOf(o.Scenario, s.Scenario),
		StartedMs: r.Now().UnixMilli(), SettingsHash: r.hash(p), Skipped: skipped(s.Scenario),
	}
	if err := os.Mkdir(filepath.Join(r.Runs, rec.RunID), 0o755); err != nil {
		return nil, fmt.Errorf("folder of the run: %w", err)
	}
	if said != "" {
		rec.Notes = append(rec.Notes, said)
	}
	run := &session{Runner: r, plan: p, rec: rec, x: x}
	err = run.do(ctx)

	clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupLimit)
	defer cancel()
	said, restored := r.restore(clean)
	if said != "" {
		rec.Notes = append(rec.Notes, said)
	}
	if restored != nil {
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

func limitsOf(name string, s *settings.Scenario) record.Limits {
	l := record.Limits{
		TimeoutShareMax: s.Limits.TimeoutShareMax, P99MsMax: s.Limits.P99MsMax,
		LateAnswerShareMax: s.Limits.LateAnswerShareMax, RecoverSMax: s.Limits.RecoverSMax,
	}
	l.PauseSMax = s.Limits.PauseSMax
	// A bidder that refuses the requests answers fast and in time. The limit is
	// in no file of configs/: in spike the refusals are expected.
	if name == "steady" {
		limit := record.MaxShedShare
		l.ShedShareMax = &limit
	}
	return l
}

// skipped is what the scenario asks and stage 2 does not do, beside the checks
// and the faults.
func skipped(s *settings.Scenario) []string {
	var out []string
	if s.Budgets.DemandFactor > 0 {
		out = append(out, fmt.Sprintf("budgets.demand_factor %d: бюджеты не ограничивают (этап 4)", s.Budgets.DemandFactor))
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
func (p *plan) services(running []orch.Container, lab map[string]string) (restart []orch.Service, replaced replacements, err error) {
	replaced.Run = lab["DSP_LAB_RUN_ID"]
	env := map[string]map[string]string{}
	for _, name := range []string{"bidder", "control", "lab"} {
		env[name] = maps.Clone(lab)
	}
	changed := map[string]bool{}
	for key, value := range p.settings.Services {
		for _, service := range ownersOf(key) {
			if env[service] == nil {
				env[service] = map[string]string{}
			}
			env[service][settings.EnvName(key)] = value
			changed[service] = true
		}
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
			return nil, replaced, fmt.Errorf("service %s is not running: make up first", name)
		}
		before := image
		if v := p.Variant.Images[name]; v != "" {
			image = v
		}
		service := orch.Service{Name: name, Image: image, Env: env[name]}
		if changed[name] {
			service.Mark = replaced.Run
			replaced.Services = append(replaced.Services, replacedService{
				Name: name, Before: before, BeforeID: imageIDOf(running, name), Applied: image,
			})
		}
		restart = append(restart, service)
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

func imageIDOf(list []orch.Container, service string) string {
	for _, c := range list {
		if c.Service == service {
			return c.ImageID
		}
	}
	return ""
}

// asRunning gives each container the reference that names the image it runs: a
// build since its start may have moved its tag to another image, and a restart
// must not deploy that one.
func (r *Runner) asRunning(ctx context.Context, running []orch.Container) []orch.Container {
	out := slices.Clone(running)
	for i, c := range out {
		if id, err := r.stand().ImageID(ctx, c.Image); err != nil || id != c.ImageID {
			out[i].Image = c.ImageID
		}
	}
	return out
}

// images checks that the images of the variant are on this machine, before
// anything is touched.
func (r *Runner) images(ctx context.Context, v Variant) error {
	for _, service := range slices.Sorted(maps.Keys(v.Images)) {
		if _, err := r.stand().ImageID(ctx, v.Images[service]); err != nil {
			return fmt.Errorf("image of the variant for %s: %w", service, err)
		}
	}
	return nil
}

// seed imports the campaigns of the run and waits until they are in Kafka.
func (s *session) seed(ctx context.Context) (seed.Result, error) {
	p := &s.plan
	return seed.Run(ctx, seed.Options{
		ConfigDir: s.ConfigDir, Profile: s.Profile, Environ: s.Environ, Profiles: -1,
		Campaigns: p.settings.Keys.Seed.Campaigns, Scenario: p.Scenario, Sets: p.sets, Seed: p.seed,
	}, s.API, s.Now, s.Log)
}

func (p *plan) market() (*market.Model, error) {
	return market.New(p.settings.Traffic, p.settings.Keys.Seed.Campaigns)
}
