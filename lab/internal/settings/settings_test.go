package settings

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const repoConfigs = "../../../configs"

// configs copies the files of the repository and applies one change: old is
// replaced by new in file.
func configs(t *testing.T, file, old, new string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"traffic.yaml", "scenarios.yaml", "exchanges.yaml", "default.yaml", "laptop.yaml"} {
		data, err := os.ReadFile(filepath.Join(repoConfigs, name))
		if err != nil {
			t.Fatal(err)
		}
		text := string(data)
		if name == file {
			if !strings.Contains(text, old) {
				t.Fatalf("%s has no %q", file, old)
			}
			text = strings.Replace(text, old, new, 1)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func load(t *testing.T) *Files {
	t.Helper()
	f, err := Load(repoConfigs, "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// A mistake in every file names the file and the key.
func TestMistakesNameTheKey(t *testing.T) {
	for _, tc := range []struct{ name, file, old, new, want string }{
		{"traffic unknown", "traffic.yaml", "seed: 1", "seed: 1\nsed: 2", "traffic.yaml: sed: unknown key"},
		{"traffic missing", "traffic.yaml", "render_share: 0.9\n", "", "traffic.yaml: render_share: missing key"},
		{"traffic nested unknown", "traffic.yaml", "domain_sigma: 0.3", "domain_sigma: 0.3, x: 1", "competitor_cpm.x: unknown key"},
		{"traffic nested missing", "traffic.yaml", ", hour_of_day: 0.15", "", "ctr_effects.hour_of_day: missing key"},
		{"traffic type", "traffic.yaml", "users: 1000000", "users: 1.5", "users: want a whole number"},
		{"traffic string", "traffic.yaml", "base_ctr: 0.005", `base_ctr: "0.005"`, "base_ctr: want a number"},
		{"traffic range", "traffic.yaml", "consent_share: 0.9", "consent_share: 1.9", "consent_share: want"},
		{"traffic sum", "traffic.yaml", "300x250: 0.35", "300x250: 0.45", "sizes: want shares"},
		{"traffic size", "traffic.yaml", "728x90", "728-90", "sizes.728-90"},
		{"traffic hours", "traffic.yaml", "0.046, 0.030]", "0.076]", "day_curve: want 24 values"},
		{"traffic twice", "traffic.yaml", "seed: 1", "seed: 1\nseed: 2", "seed: key given twice"},
		{"scenario unknown", "scenarios.yaml", "  warmup: 10s", "  warmpu: 10s", "smoke.warmpu: unknown key"},
		{"scenario missing", "scenarios.yaml", "  verify: [latency, valid, events, budget, over]\n", "", "smoke.verify: missing key"},
		{"scenario nested", "scenarios.yaml", "p99_ms_max: 50", "p99_ms: 50", "smoke.limits.p99_ms: unknown key"},
		{"scenario duration", "scenarios.yaml", "duration: 1m", "duration: 1", "smoke.duration"},
		{"scenario shape", "scenarios.yaml", "{shape: const, rps: 200}", "{shape: const}", "smoke.load.rps"},
		{"scenario foreign", "scenarios.yaml", "{shape: const, rps: 200}", "{shape: const, rps: 200, step_rps: 1}", "smoke.load.step_rps"},
		{"scenario check", "scenarios.yaml", "[latency, valid, events, budget, over]", "[latency, speed]", "smoke.verify"},
		{"scenario setting", "scenarios.yaml", "budget.bid_exp_s: 5", "budgett.bid_exp_s: 5", "settings.budgett.bid_exp_s: unknown key"},
		{"scenario setting value", "scenarios.yaml", "budget.bid_exp_s: 5", "budget.bid_exp_s: x", "budget.bid_exp_s"},
		{"scenario market", "scenarios.yaml", "market: {users: 50000,", "market: {userz: 50000,", "day.market.userz: unknown key"},
		{"scenario market value", "scenarios.yaml", "base_ctr: 0.02,", "base_ctr: 2,", "base_ctr"},
		{"exchange unknown", "exchanges.yaml", "qps_limit: 0", "qps_limit: 0\n    color: red", "exchanges[0].color: unknown key"},
		{"exchange missing", "exchanges.yaml", "    sends_burl: true", "    #", "exchanges[0].sends_burl: missing key"},
		{"exchange value", "exchanges.yaml", "id: 2", "id: 1", "exchanges[1].id"},
		{"competitor sigma", "traffic.yaml", "sigma: 0.7, domain_sigma", "sigma: 20, domain_sigma", "competitor_cpm.sigma"},
		{"competitor domain sigma", "traffic.yaml", "domain_sigma: 0.3", "domain_sigma: 20", "competitor_cpm.domain_sigma"},
		{"competitor median", "traffic.yaml", "{median: 35,", "{median: 1e16,", "competitor_cpm.median"},
		{"value median", "traffic.yaml", "{median: 14,", "{median: 1e16,", "campaign_value_cpm.median"},
		{"floor median", "traffic.yaml", "{median: 15,", "{median: 1e16,", "floor_cpm.median"},
		{"tiny ctr", "traffic.yaml", "base_ctr: 0.005", "base_ctr: 1e-17", "base_ctr"},
		{"tiny cvr", "traffic.yaml", "base_cvr: 0.02", "base_cvr: 1e-17", "base_cvr"},
		{"endless delay", "traffic.yaml", "{median: 1200,", "{median: 1e18,", "render_delay_ms.median"},
		{"no effect of a section", "scenarios.yaml", "budget.bid_exp_s: 5", "kafka.retention_bytes: 5", "settings.kafka.retention_bytes: unknown key"},
		{"scenario seed typo", "scenarios.yaml", "budget.bid_exp_s: 5", "seed.campaign: 5", "settings.seed.campaign: unknown key"},
		{"default missing", "default.yaml", "  global_max_bid_micros:", "  renamed:", "bidder.global_max_bid_micros: missing key"},
		{"default type", "default.yaml", "open_window_s: 70", "open_window_s: soon", "budget.open_window_s"},
		{"default zero", "default.yaml", "bid_exp_s: 60", "bid_exp_s: 0", "budget.bid_exp_s"},
		{"profile unknown", "laptop.yaml", "profiles: 1000000", "profiles: 1000000, x: 1", "seed.x: unknown key"},
		{"profile missing", "laptop.yaml", "campaigns: 50000, ", "", "seed.campaigns: missing key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(configs(t, tc.file, tc.old, tc.new), "laptop", nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRepositoryFiles(t *testing.T) {
	f := load(t)
	if len(f.Scenarios()) != 9 {
		t.Errorf("scenarios: %v", f.Scenarios())
	}
	run, err := f.Resolve("day", nil)
	if err != nil {
		t.Fatal(err)
	}
	s := run.Scenario
	if s.TimeScale != 60 || run.Traffic.Users != 50000 || run.Traffic.RenderDelayMs.Median != 300 {
		t.Errorf("day: %+v, traffic %+v", s, run.Traffic)
	}
	if run.Services["budget.bid_exp_s"] != "5" || run.Keys.BidExpS != 5 || run.Keys.OpenWindowS != 8 {
		t.Errorf("settings: %v %+v", run.Services, run.Keys)
	}
	// The alias of the second scenario gives the same settings.
	learn, err := f.Resolve("learn", nil)
	if err != nil || learn.Keys.BidExpS != 5 || learn.Traffic.BaseCTR != 0.02 || learn.Traffic.Users != 1000000 {
		t.Errorf("learn: %v %+v", err, learn)
	}
	if *run.Keys.Seed != (Seed{Advertisers: 2000, Campaigns: 50000, Profiles: 1000000}) {
		t.Errorf("seed: %+v", run.Keys.Seed)
	}
}

func TestSets(t *testing.T) {
	f := load(t)
	run, err := f.Resolve("steady", []string{
		"limits.timeout_share_max=0.001", "limits.p99_ms_max=20", "load.rps=3000", "duration=5s",
		"market.seed=7", "market.zipf.domains=1.2", "bidder.debug_delay_ms=200", "budget.bid_exp_s=9",
	})
	if err != nil {
		t.Fatal(err)
	}
	s := run.Scenario
	if *s.Limits.TimeoutShareMax != 0.001 || *s.Limits.P99MsMax != 20 || s.Load.RPS != 3000 ||
		time.Duration(s.Duration) != 5*time.Second || run.Traffic.Seed != 7 || run.Traffic.Zipf.Domains != 1.2 ||
		run.Services["bidder.debug_delay_ms"] != "200" || run.Keys.BidExpS != 9 {
		t.Errorf("%+v %+v %v", s, run.Keys, run.Services)
	}
	if EnvName("bidder.debug_delay_ms") != "DSP_BIDDER_DEBUG_DELAY_MS" {
		t.Error(EnvName("bidder.debug_delay_ms"))
	}
	// Overrides of one run do not stay for the next.
	again, err := f.Resolve("steady", nil)
	if err != nil || again.Scenario.Load.RPS != 2000 || again.Traffic.Seed != 1 || len(again.Services) != 0 {
		t.Errorf("%v %+v", err, again)
	}
	for set, want := range map[string]string{
		"load.rp=1":                 "load.rp: unknown key",
		"limits.p99=1":              "limits.p99: unknown key",
		"market.sed=1":              "sed: unknown key",
		"biddr.top_k=1":             "biddr.top_k: unknown key",
		"lab.run_id=x":              "lab.run_id: unknown key",
		"load.rps":                  "want key=value",
		"load.rps=fast":             "load.rps",
		"budget.open_window_s=-1":   "budget.open_window_s",
		"duration.x=1":              "duration",
		"budgets.demand_factor=1.5": "demand_factor",
		"kafka.retention_bytes=1":   "kafka.retention_bytes: unknown key",
		"kafka.partitions.events=1": "kafka.partitions.events: unknown key",
		"goals.rps_after_stage_5=1": "goals.rps_after_stage_5: unknown key",
		"replicas.bidder=1":         "replicas.bidder: unknown key",
		"seed.profiles=10":          "seed.profiles",
		"seed.campaign=10":          "seed.campaign: unknown key",
		"seed.campaigns=0":          "seed.campaigns",
		"seed.campaigns=many":       "seed.campaigns",
	} {
		if _, err := f.Resolve("steady", []string{set}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("--set %s: %v, want %q", set, err, want)
		}
	}
	if _, err := f.Resolve("stead", nil); err == nil || !strings.Contains(err.Error(), "stead") {
		t.Error(err)
	}
}

// seed.* of a scenario and of --set changes Keys.Seed and goes to no service.
func TestSeedSettings(t *testing.T) {
	f := load(t)
	run, err := f.Resolve("steady", []string{"seed.campaigns=10", "seed.advertisers=3"})
	if err != nil {
		t.Fatal(err)
	}
	if *run.Keys.Seed != (Seed{Advertisers: 3, Campaigns: 10, Profiles: 1000000}) || len(run.Services) != 0 {
		t.Errorf("%+v %v", run.Keys.Seed, run.Services)
	}
	dir := configs(t, "scenarios.yaml", "budget.bid_exp_s: 5", "seed.campaigns: 7, budget.bid_exp_s: 5")
	g, err := Load(dir, "laptop", []string{"DSP_SEED_CAMPAIGNS=8"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		scenario string
		sets     []string
		want     int
	}{{"steady", nil, 8}, {"day", nil, 7}, {"day", []string{"seed.campaigns=9"}, 9}} {
		run, err := g.Resolve(tc.scenario, tc.sets)
		if err != nil || run.Keys.Seed.Campaigns != tc.want || run.Services["seed.campaigns"] != "" {
			t.Errorf("%s %v: %v %+v", tc.scenario, tc.sets, err, run)
		}
	}
	// A typo in a variable is not silent.
	_, err = Load(repoConfigs, "laptop", []string{"DSP_SEED_CAMPAIGN=10"})
	if err == nil || !strings.Contains(err.Error(), "DSP_SEED_CAMPAIGN:") || strings.Contains(err.Error(), "10") {
		t.Error(err)
	}
	plain, err := Load(repoConfigs, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Resolve("", []string{"seed.campaigns=10"}); err == nil || !strings.Contains(err.Error(), "seed.campaigns") {
		t.Error(err)
	}
}

// The order of TZ 5: the file, the profile, then the variable.
func TestVariables(t *testing.T) {
	f, err := Load(repoConfigs, "laptop", []string{"DSP_BUDGET_BID_EXP_S=11", "DSP_SEED_CAMPAIGNS=123"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := f.Resolve("", nil)
	if err != nil || run.Keys.BidExpS != 11 || run.Keys.Seed.Campaigns != 123 {
		t.Errorf("%v %+v", err, run)
	}
	if _, err := Load(repoConfigs, "laptop", []string{"DSP_BUDGET_BID_EXP_S=x"}); err == nil ||
		!strings.Contains(err.Error(), "DSP_BUDGET_BID_EXP_S") {
		t.Error(err)
	}
	// Without a profile there are no sizes of a seed.
	plain, err := Load(repoConfigs, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if run, err := plain.Resolve("", nil); err != nil || run.Keys.Seed != nil {
		t.Errorf("%v %+v", err, run)
	}
}

// A run may not reach the business days of the next one, a week later.
func TestLengthOfARun(t *testing.T) {
	t.Parallel()
	f := load(t)
	for _, c := range []struct {
		scenario string
		sets     []string
		refused  string // a part of the error, "" if the run is allowed
	}{
		{"day", []string{"duration=2h48m"}, ""},
		{"day", []string{"duration=2h48m1s"}, "the longest duration is 2h48m0s"},
		{"day", []string{"duration=2h47m", "warmup=1m"}, ""},
		{"day", []string{"duration=2h47m1s", "warmup=1m"}, "warmup 1m0s the longest duration is 2h47m0s"},
		{"day", []string{"warmup=2h48m"}, "the warm-up alone"},
		{"day", []string{"duration=2562047h"}, "the longest duration is 2h48m0s"},
		{"steady", []string{"duration=167h59m"}, ""},
		{"steady", []string{"duration=167h59m1s"}, "the longest duration is 167h59m0s"},
		{"learn", nil, ""},
		// A ramp has no duration: lab run stops it after 3 hours at the latest.
		{"ramp", []string{"time_scale=56"}, ""},
		{"ramp", []string{"time_scale=57"}, "want a time_scale up to 56"},
	} {
		_, err := f.Resolve(c.scenario, c.sets)
		if (err == nil) != (c.refused == "") || err != nil && !strings.Contains(err.Error(), c.refused) {
			t.Error(c.scenario, c.sets, err)
		}
	}
}

func TestLimitOfTheTrace(t *testing.T) {
	t.Parallel()
	f := load(t)
	run, err := f.Resolve("spike", nil)
	if err != nil {
		t.Fatal(err)
	}
	if v := run.Scenario.Limits.TraceP99Ms; v == nil || *v != 45 || run.Scenario.Limits.P99MsMax != nil {
		t.Error(run.Scenario.Limits)
	}
	if _, err := f.Resolve("spike", []string{"limits.trace_p99_ms=0"}); err == nil ||
		!strings.Contains(err.Error(), "limits.trace_p99_ms") {
		t.Error(err)
	}
}
