package config

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const repoConfigs = "../../configs"

func write(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// without returns the repository default.yaml with the keys removed. A key is a
// path such as "model.ftrl.alpha".
func without(t *testing.T, keys ...string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoConfigs, "default.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		node, names := doc.Content[0], strings.Split(key, ".")
		for n, name := range names {
			i := 0
			for i < len(node.Content) && node.Content[i].Value != name {
				i += 2
			}
			if i >= len(node.Content) {
				t.Fatalf("default.yaml has no key %q", key)
			}
			if n == len(names)-1 {
				node.Content = slices.Delete(node.Content, i, i+2)
			} else {
				node = node.Content[i+1]
			}
		}
	}
	out, err := yaml.Marshal(&doc)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestRepositoryConfigs(t *testing.T) {
	for _, profile := range []string{"", "laptop", "cluster"} {
		if _, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_PROFILE=" + profile}); err != nil {
			t.Errorf("profile %q: %v", profile, err)
		}
	}
}

func TestLayering(t *testing.T) {
	dir := write(t, map[string]string{
		"default.yaml": without(t),
		"laptop.yaml": `
bidder: {admin_addr: ":1", top_k: 20, max_imps: 2}
budget: {day_curve: [1]}
model: {ftrl: {beta: 2}}
kafka: {partitions: {events: 6, requests.sample: 3}}
`,
	})
	cfg, err := Load([]string{
		"DSP_CONFIG_DIR=" + dir, "DSP_PROFILE=laptop", "PATH=/bin",
		"DSP_BIDDER_TOP_K=30",
		"DSP_KAFKA_PARTITIONS_REQUESTS_SAMPLE=12",
		"DSP_MODEL_FTRL_L1=3",
		"DSP_LAB_RUN_ID=a: [b", // strings are not parsed as YAML
		"DSP_TRACKER_ADMIN_ADDR=:2",
	})
	if err != nil {
		t.Fatal(err)
	}
	got := []any{
		cfg.Bidder.TopK, cfg.Bidder.MaxImps, cfg.Bidder.DrainS, // env, profile, default
		cfg.Model.FTRL, cfg.Kafka.Partitions.Events, cfg.Kafka.Partitions.RequestsSample,
		cfg.Lab.RunID, cfg.AdminAddr("tracker"), cfg.AdminAddr("billing"),
	}
	want := []any{30, 2, 15, FTRL{Alpha: 0.1, Beta: 2, L1: 3, L2: 1}, 6, 12, "a: [b", ":2", ":1"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if !slices.Equal(cfg.Budget.DayCurve, []float64{1}) {
		t.Errorf("a list must be replaced, got %v", cfg.Budget.DayCurve)
	}
}

func TestErrors(t *testing.T) {
	const ok = "bidder: {admin_addr: \":1\"}\n"
	full := without(t)
	const leak = "hunter2hunter2"
	tests := []struct {
		name string
		file string
		env  []string
		want string
	}{
		{"unknown section", ok + "biddr: {}", nil, `unknown key "biddr"`},
		{"unknown nested key", ok + "model: {ftrl: {gamma: " + leak + "}}", nil, `unknown key "model.ftrl.gamma"`},
		{"unknown topic", ok + "kafka: {partitions: {requests: 1}}", nil, `unknown key "kafka.partitions.requests"`},
		{"secret in a file", ok + "token_keys: " + leak, nil, `unknown key "token_keys"`},
		{"duplicate", ok + "seed: {campaigns: 1, campaigns: 2}", nil, `duplicate key "seed.campaigns"`},
		{"null", ok + "seed: {campaigns: }", nil, `key "seed.campaigns" has no value`},
		{"wrong type", ok + "seed: {campaigns: " + leak + "}", nil, `key "seed.campaigns": expected int`},
		{"fraction for int", ok + "seed: {campaigns: 1.0}", nil, `expected int`},
		{"bad list element", ok + "budget: {day_curve: [1, " + leak + "]}", nil, `key "budget.day_curve": expected []float64`},
		{"scalar for section", ok + "seed: " + leak, nil, `key "seed": expected a mapping`},
		{"syntax", ok + "seed: *" + leak, nil, `invalid YAML`},
		{"two documents", ok + "---\nseed: {}", nil, `more than one YAML document`},
		{"no admin address", "bidder: {admin_addr: \"\"}", nil, `bidder.admin_addr is not set`},
		{"unknown variable", ok, []string{"DSP_BIDDER_TOPK=" + leak}, `unknown environment variable DSP_BIDDER_TOPK`},
		{"misspelled secret", ok, []string{"DSP_TOKEN_KEY=" + leak}, `unknown environment variable DSP_TOKEN_KEY`},
		{"section as variable", ok, []string{"DSP_KAFKA=" + leak}, `unknown environment variable DSP_KAFKA`},
		{"dotted variable", ok, []string{"DSP_KAFKA_PARTITIONS_REQUESTS.SAMPLE=1"}, `unknown environment variable`},
		{"bad int", ok, []string{"DSP_BIDDER_TOP_K=" + leak}, `environment variable DSP_BIDDER_TOP_K: expected int`},
		{"bad alias", ok, []string{"DSP_BIDDER_TOP_K=*" + leak}, `environment variable DSP_BIDDER_TOP_K: expected int`},
		{"empty int", ok, []string{"DSP_BIDDER_TOP_K="}, `expected int`},
		{"profile path", ok, []string{"DSP_PROFILE=../" + leak}, `DSP_PROFILE: invalid profile name`},
		{"missing profile", ok, []string{"DSP_PROFILE=nope"}, `nope.yaml`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := write(t, map[string]string{"default.yaml": full, "p.yaml": tt.file})
			env := append([]string{"DSP_CONFIG_DIR=" + dir, "DSP_PROFILE=p", "DSP_TOKEN_KEYS=" + leak}, tt.env...)
			_, err := Load(env)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %v, want %q", err, tt.want)
			}
			if strings.Contains(err.Error(), leak) {
				t.Errorf("error contains the value: %v", err)
			}
		})
	}
}

func TestProfileUnknownKey(t *testing.T) {
	dir := write(t, map[string]string{"default.yaml": without(t), "p.yaml": "goals: {rps: 1}"})
	_, err := Load([]string{"DSP_CONFIG_DIR=" + dir, "DSP_PROFILE=p"})
	if err == nil || !strings.Contains(err.Error(), "p.yaml") || !strings.Contains(err.Error(), `"goals.rps"`) {
		t.Fatalf("got %v", err)
	}
}

// The repository files leave the Kafka address and replication unset; loading
// must succeed without them and take them from variables.
func TestKafkaAddressFromVariables(t *testing.T) {
	cfg, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_PROFILE=laptop"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Kafka.Brokers != "" || cfg.Kafka.Replication != 0 {
		t.Errorf("a default appeared: %q, %d", cfg.Kafka.Brokers, cfg.Kafka.Replication)
	}
	cfg, err = Load([]string{
		"DSP_CONFIG_DIR=" + repoConfigs,
		"DSP_KAFKA_BROKERS=a:9092,b:9092", "DSP_KAFKA_REPLICATION=3",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Kafka.Brokers != "a:9092,b:9092" || cfg.Kafka.Replication != 3 {
		t.Errorf("got %q, %d", cfg.Kafka.Brokers, cfg.Kafka.Replication)
	}
	_, err = Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_KAFKA_REPLICATION=three"})
	if err == nil || !strings.Contains(err.Error(), "DSP_KAFKA_REPLICATION: expected int") {
		t.Errorf("got %v", err)
	}
}

func TestSecretIsNeverPrinted(t *testing.T) {
	const value = "1:0123456789abcdef"
	cfg, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_TOKEN_KEYS=" + value})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Secrets.TokenKeys.Reveal() != value {
		t.Fatal("secret was not read")
	}
	var out strings.Builder
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		fmt.Fprintf(&out, verb, cfg.Secrets.TokenKeys)
		fmt.Fprintf(&out, verb, cfg)
		fmt.Fprintf(&out, verb, *cfg)
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	out.Write(encoded)
	log := slog.New(slog.NewJSONHandler(&out, nil))
	log.Info("x", "key", cfg.Secrets.TokenKeys, "secrets", cfg.Secrets, "config", cfg)
	slog.New(slog.NewTextHandler(&out, nil)).Info("x", "secrets", cfg.Secrets, "config", cfg)
	// The last one is the value in hex, as %x would print it.
	for _, leak := range []string{value, "0123456789abcdef", "303132333435"} {
		if strings.Contains(out.String(), leak) {
			t.Errorf("output contains %q", leak)
		}
	}
}

// Two keys must not map to one variable name, or one of them could not be set.
func TestVariableNamesAreUnique(t *testing.T) {
	var count func(reflect.Type) int
	count = func(t reflect.Type) int {
		if t.Kind() != reflect.Struct {
			return 1
		}
		n := 0
		for _, index := range fieldsOf(t) {
			n += count(t.FieldByIndex(index).Type)
		}
		return n
	}
	names := envKeys(reflect.ValueOf(&Config{}).Elem())
	if got, want := len(names), count(reflect.TypeFor[Config]()); got != want {
		t.Errorf("%d variable names for %d settings", got, want)
	}
}

// Storage connections and their passwords come from variables only.
func TestStorageFromVariables(t *testing.T) {
	cfg, err := Load([]string{"DSP_CONFIG_DIR=" + repoConfigs, "DSP_PROFILE=laptop"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Postgres != (Postgres{}) || cfg.ClickHouse != (ClickHouse{}) {
		t.Errorf("a default appeared: %+v, %+v", cfg.Postgres, cfg.ClickHouse)
	}
	cfg, err = Load([]string{
		"DSP_CONFIG_DIR=" + repoConfigs,
		"DSP_POSTGRES_ADDR=p:5432", "DSP_POSTGRES_USER=pu", "DSP_POSTGRES_DATABASE=pd", "DSP_POSTGRES_PASSWORD=pp-secret",
		"DSP_CLICKHOUSE_ADDR=c:9000", "DSP_CLICKHOUSE_USER=cu", "DSP_CLICKHOUSE_DATABASE=cd", "DSP_CLICKHOUSE_PASSWORD=cp-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Postgres != (Postgres{"p:5432", "pu", "pd"}) || cfg.ClickHouse != (ClickHouse{"c:9000", "cu", "cd"}) {
		t.Errorf("got %+v, %+v", cfg.Postgres, cfg.ClickHouse)
	}
	if cfg.Secrets.PostgresPassword.Reveal() != "pp-secret" || cfg.Secrets.ClickHousePassword.Reveal() != "cp-secret" {
		t.Error("passwords were not read")
	}
	if out := fmt.Sprintf("%+v %#v", cfg, cfg.Secrets); strings.Contains(out, "-secret") {
		t.Error("a password is printed")
	}
}
