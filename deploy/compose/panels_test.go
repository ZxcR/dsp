package compose_test

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

type query struct {
	Expr       string `json:"expr"`
	Datasource struct {
		UID string `json:"uid"`
	} `json:"datasource"`
}

var metricSources = []string{
	"../../lab/internal/exchange/metrics.go", "../../services/bidder/internal/metrics/metrics.go",
	"../../services/control/internal/api/api.go", "../../services/control/internal/publish/publish.go",
	"../../services/control/internal/snapshot/snapshot.go",
	"../../platform/kafka/lag.go", "../../platform/obs/grpcobs/grpcobs.go",
}

var ownMetric = regexp.MustCompile(`\b(?:lab|bidder|control|kafka|grpc)_[a-z_]+`)

// has tells whether sources register the metric, or the histogram it is a part of.
func has(sources, name string) bool {
	for _, suffix := range []string{"_bucket", "_count", "_sum"} {
		name = strings.TrimSuffix(name, suffix)
	}
	return strings.Contains(sources, `"`+name+`"`)
}

// The panels "Exchange", "Bidder" and "Services" (TZ 8) ask only for metrics
// that the programs have, and mark the start and the end of a run.
func TestPanels(t *testing.T) {
	sources := ""
	for _, file := range metricSources {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		sources += string(data)
	}
	datasources, err := os.ReadFile("grafana/datasources.yaml")
	if err != nil || !strings.Contains(string(datasources), "uid: prometheus\n") {
		t.Fatalf("no data source with uid prometheus: %v", err)
	}
	for file, title := range map[string]string{"exchange": "Биржа", "bidder": "Бидер", "services": "Сервисы"} {
		data, err := os.ReadFile("../grafana/" + file + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var dashboard struct {
			Title  string `json:"title"`
			Panels []struct {
				Title   string  `json:"title"`
				Targets []query `json:"targets"`
			} `json:"panels"`
			Annotations struct {
				List []struct {
					Expr string `json:"expr"`
				} `json:"list"`
			} `json:"annotations"`
		}
		if err := json.Unmarshal(data, &dashboard); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if dashboard.Title != title || len(dashboard.Panels) == 0 {
			t.Errorf("%s: title %q with %d panels", file, dashboard.Title, len(dashboard.Panels))
		}
		check := func(where, expr string) {
			for _, name := range ownMetric.FindAllString(expr, -1) {
				if !has(sources, name) {
					t.Errorf("%s: %s: no metric %s", file, where, name)
				}
			}
		}
		for _, p := range dashboard.Panels {
			if len(p.Targets) == 0 {
				t.Errorf("%s: %s: no query", file, p.Title)
			}
			for _, q := range p.Targets {
				if q.Expr == "" || q.Datasource.UID != "prometheus" {
					t.Errorf("%s: %s: query %+v", file, p.Title, q)
				}
				check(p.Title, q.Expr)
			}
		}
		// A time per request of an idle bidder is +Inf, unless the divisor
		// drops the seconds without requests.
		for _, p := range dashboard.Panels {
			for _, q := range p.Targets {
				if _, divisor, ok := strings.Cut(q.Expr, " / "); ok && !strings.HasSuffix(divisor, "> 0)") {
					t.Errorf("%s: %s: divides by a value that may be zero: %s", file, p.Title, q.Expr)
				}
			}
		}
		if len(dashboard.Annotations.List) != 2 {
			t.Errorf("%s: want marks of the start and the end of a run", file)
		}
		for _, a := range dashboard.Annotations.List {
			if !strings.Contains(a.Expr, "lab_run_active") {
				t.Errorf("%s: mark %q", file, a.Expr)
			}
			check("annotation", a.Expr)
		}
	}
}

// What task 207 asks to see of control and of the changes in the bidder.
func TestPanelsOfTheCampaigns(t *testing.T) {
	for file, metrics := range map[string][]string{
		"services": {
			"control_publisher_leader", "control_outbox_oldest_unpublished_seconds",
			"control_outbox_publish_delay_seconds_bucket", "control_snapshot_build_seconds", "control_snapshot_bytes",
			"build_info", "grpc_server_handled_total", "grpc_server_handling_seconds_bucket",
		},
		"bidder": {
			"bidder_snapshot_age_seconds", "bidder_rebuild_seconds_sum", "bidder_update_apply_seconds_bucket",
			"bidder_kill_switch", "bidder_updates_unknown_total", "kafka_consumer_lag_seconds",
			"kafka_consumer_lag_messages",
		},
	} {
		data, err := os.ReadFile("../grafana/" + file + ".json")
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range metrics {
			if !strings.Contains(string(data), name) {
				t.Errorf("%s: no panel of %s", file, name)
			}
		}
	}
}
