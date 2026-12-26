package compose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func alertRules(t *testing.T) (rules []struct {
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	Annotations map[string]string `yaml:"annotations"`
}) {
	t.Helper()
	data, err := os.ReadFile("prometheus/alerts.yml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Groups []struct {
			Rules yaml.Node `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	for _, g := range file.Groups {
		part := rules[:0:0]
		if err := g.Rules.Decode(&part); err != nil {
			t.Fatal(err)
		}
		rules = append(rules, part...)
	}
	return rules
}

// Each alarm asks for a metric that a program has and names an instruction with
// the three parts of TZ 8, and Prometheus loads the file.
func TestAlerts(t *testing.T) {
	sources := ""
	for _, file := range metricSources {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		sources += string(data)
	}
	rules := alertRules(t)
	if len(rules) != 3 {
		t.Fatalf("%d alarms", len(rules))
	}
	for _, r := range rules {
		names := ownMetric.FindAllString(r.Expr, -1)
		if len(names) == 0 {
			t.Errorf("%s: no metric in %q", r.Alert, r.Expr)
		}
		for _, name := range names {
			if !has(sources, name) {
				t.Errorf("%s: no metric %s", r.Alert, name)
			}
		}
		text, err := os.ReadFile("../../" + r.Annotations["runbook"])
		if err != nil {
			t.Errorf("%s: %v", r.Alert, err)
			continue
		}
		for _, part := range []string{"## Что проверить", "## Что сделать", "## Как убедиться, что прошло", r.Alert} {
			if !strings.Contains(string(text), part) {
				t.Errorf("%s: the instruction has no %q", r.Alert, part)
			}
		}
	}
	// TZ 8 and decision 020: after a reset of the topic control is restarted.
	text, err := os.ReadFile("../../docs/runbooks/bidder-snapshot-old.md")
	if err != nil || !strings.Contains(string(text), "deploy/compose/dc.sh restart --no-deps control") {
		t.Errorf("no restart of control after a reset of the topic: %v", err)
	}

	config, err := os.ReadFile("prometheus/prometheus.yml")
	if err != nil || !strings.Contains(string(config), "rule_files:\n  - /etc/prometheus/alerts.yml\n") {
		t.Errorf("Prometheus does not load the alarms: %v", err)
	}
	mount := "./prometheus/alerts.yml:/etc/prometheus/alerts.yml:ro"
	found := false
	for _, v := range services(t)["prometheus"].Volumes {
		found = found || v == mount
	}
	if !found {
		t.Errorf("prometheus has no %s", mount)
	}
}

// The thresholds, by the promtool of the image of Prometheus.
func TestAlertThresholds(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	image := regexp.MustCompile(`image: (prom/prometheus:\S+)`)
	data, err := os.ReadFile("compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m := image.FindStringSubmatch(string(data))
	if m == nil {
		t.Fatal("no image of Prometheus")
	}
	for _, name := range []string{"prometheus/alerts.yml", "alerts_test.yml"} {
		if _, err := os.ReadFile(name); err != nil { // for the test cache
			t.Fatal(err)
		}
	}
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), "docker", "run", "--rm", "--network", "none", "--memory", "128m",
		"-v", dir+":/rules:ro", "-w", "/rules", "--entrypoint", "promtool", m[1], "test", "rules", "alerts_test.yml").
		CombinedOutput()
	if err != nil {
		t.Errorf("%v: %s", err, out)
	}
}
