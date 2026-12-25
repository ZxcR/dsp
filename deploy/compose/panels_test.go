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

// The panels "Exchange" and "Bidder" (TZ 8) ask only for metrics that the two
// programs have, and mark the start and the end of a run.
func TestPanels(t *testing.T) {
	sources := ""
	for _, file := range []string{"../../lab/internal/exchange/metrics.go", "../../services/bidder/internal/metrics/metrics.go"} {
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
	own := regexp.MustCompile(`\b(?:lab|bidder)_[a-z_]+`)
	for file, title := range map[string]string{"exchange": "Биржа", "bidder": "Бидер"} {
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
			for _, name := range own.FindAllString(expr, -1) {
				name = strings.TrimSuffix(strings.TrimSuffix(name, "_bucket"), "_count")
				if !strings.Contains(sources, `"`+name+`"`) {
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
