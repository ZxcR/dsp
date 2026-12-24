package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// leafKeys lists every value of a YAML mapping; a list is one value.
func leafKeys(node *yaml.Node, prefix string) []string {
	var keys []string
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := prefix + node.Content[i].Value
		if value := node.Content[i+1]; value.Kind == yaml.MappingNode {
			keys = append(keys, leafKeys(value, key+".")...)
		} else {
			keys = append(keys, key)
		}
	}
	return keys
}

func loadFiles(t *testing.T, files map[string]string, env ...string) (*Config, error) {
	t.Helper()
	return Load(append([]string{"DSP_CONFIG_DIR=" + write(t, files)}, env...))
}

func TestEveryKeyOfDefaultFileIsRequired(t *testing.T) {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(without(t)), &doc); err != nil {
		t.Fatal(err)
	}
	keys := leafKeys(doc.Content[0], "")
	if len(keys) < 60 {
		t.Fatalf("only %d keys found in default.yaml", len(keys))
	}
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			_, err := loadFiles(t, map[string]string{"default.yaml": without(t, key)})
			if err == nil || !strings.Contains(err.Error(), key) || !strings.Contains(err.Error(), "is not set") {
				t.Errorf("error %v, want that %s is not set", err, key)
			}
		})
	}
}

// A missing key may come from a variable, and zero is a value like any other.
func TestKeyFromVariableOrZero(t *testing.T) {
	cfg, err := loadFiles(t, map[string]string{"default.yaml": without(t, "bidder.top_k", "budget.day_curve", "lab.run_id")},
		"DSP_BIDDER_TOP_K=0", "DSP_BUDGET_DAY_CURVE=[]", "DSP_LAB_RUN_ID=")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Bidder.TopK != 0 || len(cfg.Budget.DayCurve) != 0 || cfg.Lab.RunID != "" {
		t.Errorf("got %d, %v, %q", cfg.Bidder.TopK, cfg.Budget.DayCurve, cfg.Lab.RunID)
	}
	if _, err := loadFiles(t, map[string]string{
		"default.yaml": without(t, "bidder.explore_share"),
		"p.yaml":       "bidder: {explore_share: 0}",
	}, "DSP_PROFILE=p"); err != nil {
		t.Errorf("a zero in a profile: %v", err)
	}
}

func TestValueRanges(t *testing.T) {
	const leak = "hunter2"
	full := map[string]string{"default.yaml": without(t)}
	for _, tc := range []struct{ variable, value, key string }{
		{"DSP_BIDDER_GLOBAL_MAX_BID_MICROS", "0", "bidder.global_max_bid_micros"},
		{"DSP_BIDDER_GLOBAL_MAX_BID_MICROS", "-1", "bidder.global_max_bid_micros"},
		{"DSP_BIDDER_GLOBAL_MAX_BID_MICROS", "1000000001", "bidder.global_max_bid_micros"},
		{"DSP_BIDDER_DEBUG_DELAY_MS", "-1", "bidder.debug_delay_ms"},
		{"DSP_BIDDER_DEBUG_DELAY_SHARE", "-0.1", "bidder.debug_delay_share"},
		{"DSP_BIDDER_DEBUG_DELAY_SHARE", "1.01", "bidder.debug_delay_share"},
		{"DSP_BIDDER_DEBUG_DELAY_SHARE", ".nan", "bidder.debug_delay_share"},
		{"DSP_BIDDER_EVENT_URL", leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "ftp://" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://", "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://:80/" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/" + leak + "?", "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/#" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", `http://h/"` + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/'" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/ " + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/\u00a0" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/<" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://h/$" + leak, "bidder.event_url"},
		{"DSP_BIDDER_EVENT_URL", "http://u:" + leak + "@h", "bidder.event_url"},
		{"DSP_OBS_PYROSCOPE_URL", leak + ":4040", "obs.pyroscope_url"},
		{"DSP_OBS_PYROSCOPE_URL", "http://u:" + leak + "@h", "obs.pyroscope_url"},
		{"DSP_OBS_PYROSCOPE_URL", "http://h " + leak, "obs.pyroscope_url"},
	} {
		_, err := loadFiles(t, full, tc.variable+"="+tc.value)
		if err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s=%q: error %v, want %s", tc.variable, tc.value, err, tc.key)
		} else if strings.Contains(err.Error(), leak) {
			t.Errorf("%s: error contains the value: %v", tc.variable, err)
		}
	}
}

func TestVariableOnlyKeys(t *testing.T) {
	cfg, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Bidder.EventURL != "" || cfg.Bidder.DebugDelayMS != 0 || cfg.Bidder.DebugDelayShare != 0 ||
		cfg.Files.Dir != "" || cfg.Obs.PyroscopeURL != "" {
		t.Errorf("a default appeared: %+v %+v %+v", cfg.Bidder, cfg.Files, cfg.Obs)
	}

	cfg, err = Load([]string{
		"DSP_CONFIG_DIR=" + repoConfigs,
		"DSP_BIDDER_EVENT_URL=https://events.example:8443/base/",
		"DSP_BIDDER_DEBUG_DELAY_MS=50", "DSP_BIDDER_DEBUG_DELAY_SHARE=1",
		"DSP_FILES_DIR=/var/lib/dsp", "DSP_OBS_PYROSCOPE_URL=http://pyroscope:4040",
		"DSP_BIDDER_GLOBAL_MAX_BID_MICROS=1000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Bidder.EventURL != "https://events.example:8443/base/" || cfg.Bidder.DebugDelayMS != 50 ||
		cfg.Bidder.DebugDelayShare != 1 || cfg.Files.Dir != "/var/lib/dsp" || cfg.Obs.PyroscopeURL != "http://pyroscope:4040" {
		t.Errorf("got %+v %+v %+v", cfg.Bidder, cfg.Files, cfg.Obs)
	}
	if _, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_BIDDER_EVENT_URL="}); err != nil {
		t.Errorf("an empty event_url: %v", err)
	}

	for key, file := range map[string]string{
		"bidder.event_url":         `bidder: {event_url: "http://h"}`,
		"bidder.debug_delay_ms":    "bidder: {debug_delay_ms: 1}",
		"bidder.debug_delay_share": "bidder: {debug_delay_share: 1}",
		"files.dir":                "files: {dir: /x}",
		"obs.pyroscope_url":        `obs: {pyroscope_url: "http://h"}`,
	} {
		_, err := loadFiles(t, map[string]string{"default.yaml": without(t), "p.yaml": file}, "DSP_PROFILE=p")
		if err == nil || !strings.Contains(err.Error(), key) || !strings.Contains(err.Error(), "p.yaml") {
			t.Errorf("%s in a file: %v", key, err)
		}
	}
}

const goodExchange = "{id: 1, name: a, enabled: true, currency: RUB, default_auction_type: 1, sends_burl: false, qps_limit: 0}"

func exchangesFrom(t *testing.T, body string) ([]Exchange, error) {
	t.Helper()
	cfg, err := loadFiles(t, map[string]string{"default.yaml": without(t), "exchanges.yaml": body})
	if err != nil {
		t.Fatal(err)
	}
	return cfg.LoadExchanges()
}

func TestRepositoryExchanges(t *testing.T) {
	cfg, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_PROFILE=laptop"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := cfg.LoadExchanges()
	if err != nil {
		t.Fatal(err)
	}
	want := []Exchange{
		{ID: 1, Name: "lab-main", Enabled: true, Currency: "RUB", DefaultAuctionType: 1, SendsBurl: true},
		{ID: 2, Name: "lab-noburl", Enabled: true, Currency: "RUB", DefaultAuctionType: 1},
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("got %+v", got)
	}
}

func TestExchangeLimits(t *testing.T) {
	got, err := exchangesFrom(t, "exchanges:\n- "+strings.NewReplacer("id: 1", "id: 65535", "type: 1", "type: 2",
		"qps_limit: 0", "qps_limit: 7").Replace(goodExchange))
	if err != nil {
		t.Fatal(err)
	}
	if got[0].ID != 65535 || got[0].DefaultAuctionType != 2 || got[0].QPSLimit != 7 {
		t.Errorf("got %+v", got[0])
	}
	if got, err := exchangesFrom(t, "exchanges: []"); err != nil || len(got) != 0 {
		t.Errorf("empty list: %v, %v", got, err)
	}
}

func TestExchangeErrors(t *testing.T) {
	const leak = "hunter2"
	list := func(entries ...string) string { return "exchanges: [" + strings.Join(entries, ", ") + "]" }
	with := func(old, new string) string { return list(strings.Replace(goodExchange, old, new, 1)) }
	second := strings.NewReplacer("id: 1", "id: 2", "name: a", "name: b").Replace(goodExchange)
	for name, tc := range map[string]struct{ body, want string }{
		"empty file":      {"", `"exchanges" is not set`},
		"empty mapping":   {"{}", `"exchanges" is not set`},
		"not a mapping":   {leak, "expected a mapping"},
		"unknown section": {list() + "\nextra: " + leak, `unknown key "extra"`},
		"duplicate list":  {"exchanges: []\nexchanges: []", "duplicate key"},
		"null list":       {"exchanges:", "expected a list"},
		"scalar list":     {"exchanges: " + leak, "expected a list"},
		"scalar entry":    {list(leak), "exchanges[0]"},
		"unknown key":     {with("id: 1", "id: 1, extra: "+leak), `"exchanges[0].extra"`},
		"duplicate key":   {with("id: 1", "id: 1, id: 2"), `duplicate key "exchanges[0].id"`},
		"null":            {with("name: a", "name: "), `"exchanges[0].name" has no value`},
		"id too large":    {with("id: 1", "id: 65536"), "exchanges[0].id"},
		"negative id":     {with("id: 1", "id: -1"), "exchanges[0].id"},
		"fraction id":     {with("id: 1", "id: 1.0"), "exchanges[0].id"},
		"word for bool":   {with("enabled: true", "enabled: yes"), "exchanges[0].enabled"},
		"name with slash": {with("name: a", "name: "+leak+"/x"), "exchanges[0].name"},
		"name with dots":  {with("name: a", `name: ".."`), "exchanges[0].name"},
		"empty name":      {with("name: a", `name: ""`), "exchanges[0].name"},
		"lower currency":  {with("currency: RUB", "currency: rub"), "exchanges[0].currency"},
		"long currency":   {with("currency: RUB", "currency: RUBL"), "exchanges[0].currency"},
		"auction type 0":  {with("type: 1", "type: 0"), "exchanges[0].default_auction_type"},
		"auction type 3":  {with("type: 1", "type: 3"), "exchanges[0].default_auction_type"},
		"negative qps":    {with("qps_limit: 0", "qps_limit: -1"), "exchanges[0].qps_limit"},
		"same id":         {list(goodExchange, strings.Replace(second, "id: 2", "id: 1", 1)), "exchanges[1].id"},
		"same name":       {list(goodExchange, strings.Replace(second, "name: b", "name: a", 1)), "exchanges[1].name"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := exchangesFrom(t, tc.body)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "exchanges.yaml") {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error(), leak) {
				t.Errorf("error contains the value: %v", err)
			}
		})
	}
	for _, field := range []string{
		"id: 1, ", "name: a, ", "enabled: true, ", "currency: RUB, ",
		"default_auction_type: 1, ", "sends_burl: false, ", ", qps_limit: 0",
	} {
		key := strings.Trim(field[:strings.Index(field, ":")], ", ")
		_, err := exchangesFrom(t, with(field, ""))
		if err == nil || !strings.Contains(err.Error(), `"exchanges[0].`+key+`" is not set`) {
			t.Errorf("without %s: %v", key, err)
		}
	}
}

func TestExchangesFileMissing(t *testing.T) {
	dir := write(t, map[string]string{"default.yaml": without(t)})
	cfg, err := Load([]string{"DSP_CONFIG_DIR=" + dir})
	if err != nil {
		t.Fatal(err) // only the programs that need exchanges read the file
	}
	_, err = cfg.LoadExchanges()
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "exchanges.yaml")) {
		t.Errorf("got %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "exchanges.yaml"), []byte("exchanges: ["), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = cfg.LoadExchanges(); err == nil || !strings.Contains(err.Error(), "invalid YAML") {
		t.Errorf("got %v", err)
	}
}
