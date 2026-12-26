package seed

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/controltest"
)

type memory struct{ handler http.Handler }

func (m memory) RoundTrip(req *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	m.handler.ServeHTTP(w, req)
	return w.Result(), nil
}

func api(fake *controltest.Control) *controlapi.Client {
	c := controlapi.New([]string{controlapi.KeySetting + "=" + controltest.Key}, memory{fake})
	c.Import = fake.Import
	return c
}

func options(environ ...string) Options {
	return Options{
		ConfigDir: "../../../configs", Profile: "laptop", Environ: environ, Campaigns: 2000, Profiles: -1,
	}
}

func seeded(t *testing.T, fake *controltest.Control, o Options) Result {
	t.Helper()
	got, err := Run(t.Context(), o, api(fake), time.Now, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A repeat of a seed changes nothing; another seed changes the campaigns but
// not the timezone of an advertiser, which control would refuse.
func TestRepeatAndAnotherSeed(t *testing.T) {
	fake := controltest.New(time.Now)
	first := seeded(t, fake, options())
	if first.Imported != 2000 || first.LastUpdateID != 2000 || len(first.Campaigns) != 2000 {
		t.Fatal(first.Imported, first.LastUpdateID, len(first.Campaigns))
	}
	second := seeded(t, fake, options())
	if second.Imported != 0 || second.LastUpdateID != 2000 {
		t.Fatal(second.Imported, second.LastUpdateID)
	}
	for i := range first.Campaigns {
		if !proto.Equal(first.Campaigns[i], second.Campaigns[i]) {
			t.Fatal("one seed gave two campaigns", i)
		}
	}
	o := options()
	o.Seed = 2
	other := seeded(t, fake, o)
	if other.Imported < 1900 {
		t.Error("another seed changed", other.Imported)
	}
	for i := range first.Campaigns {
		if first.Campaigns[i].Timezone != other.Campaigns[i].Timezone ||
			first.Campaigns[i].AdvertiserId != other.Campaigns[i].AdvertiserId {
			t.Fatal("the advertiser of campaign", i+1, "moved")
		}
	}
	o = options()
	o.ConfigDir = seedTwo(t)
	if got := seeded(t, controltest.New(time.Now), o); proto.Equal(got.Campaigns[0], first.Campaigns[0]) {
		t.Error("the seed of the file is not read")
	}
}

// The campaigns of a larger seed are turned off: the exchange does not know
// them.
func TestSmallerSeed(t *testing.T) {
	for _, smaller := range []int{1999, 1000, 1} {
		fake := controltest.New(time.Now)
		seeded(t, fake, options())
		o := options()
		o.Campaigns = smaller
		got := seeded(t, fake, o)
		if got.Off != 2000-smaller || len(got.Campaigns) != smaller {
			t.Fatal(smaller, got.Off, len(got.Campaigns))
		}
		for id := range uint32(2000) {
			c, _ := fake.Get(id + 1)
			if want := map[bool]string{true: "active", false: "paused"}[int(id) < smaller]; c.Status != want {
				t.Fatal(smaller, id+1, c.Status)
			}
		}
	}
}

func TestOptionsOfAScenario(t *testing.T) {
	counts := func(sets ...string) (active, asap int) {
		t.Helper()
		o := options()
		o.Campaigns, o.Scenario, o.Sets = 100, "steady", sets
		for _, c := range seeded(t, controltest.New(time.Now), o).Campaigns {
			if c.Active {
				active++
			}
			if c.PacingAsap {
				asap++
			}
		}
		return active, asap
	}
	if active, asap := counts(); active != 100 || asap != 100 {
		t.Error(active, asap)
	}
	if active, asap := counts("active_campaigns=10", "budgets.pacing=even"); active != 10 || asap != 0 {
		t.Error(active, asap)
	}
}

// Nothing is reported as done before the changes are in Kafka.
func TestNotDelivered(t *testing.T) {
	fake := controltest.New(time.Now)
	readings := 0
	fake.Published = func(last uint64) (uint64, bool) {
		if readings++; readings < 3 {
			return last - 1, true
		}
		return last, true
	}
	o := options()
	o.Campaigns = 10
	seeded(t, fake, o)
	if readings != 3 {
		t.Error("returned after", readings, "readings")
	}
}

func TestProfilesAreNotCreated(t *testing.T) {
	var logs strings.Builder
	o := options()
	o.Campaigns, o.Profiles = 10, 77
	if _, err := Run(t.Context(), o, api(controltest.New(time.Now)), time.Now, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "profiles are not created at stage 2") ||
		!strings.Contains(logs.String(), "profiles_skipped=77") {
		t.Error(logs.String())
	}
}

func TestMissing(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	o := options()
	o.Profile = ""
	if _, err := Run(t.Context(), o, api(controltest.New(time.Now)), time.Now, log); err == nil ||
		!strings.Contains(err.Error(), "DSP_PROFILE") {
		t.Error(err)
	}
	fake := controltest.New(time.Now)
	c := controlapi.New(nil, memory{fake})
	c.Import = fake.Import
	_, err := Run(t.Context(), options(), c, time.Now, log)
	if _, imports := fake.Count(); err == nil || !strings.Contains(err.Error(), controlapi.KeySetting) || imports != 0 {
		t.Error(err, imports)
	}
}

// seedTwo is a copy of configs/ with another seed.
func seedTwo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("../../../configs")); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "traffic.yaml")
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.Replace(data, []byte("\nseed: 1\n"), []byte("\nseed: 2\n"), 1)
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}
