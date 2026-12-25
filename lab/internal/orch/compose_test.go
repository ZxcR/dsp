package orch

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// fake records the commands and the file of replacements each one was given.
type fake struct {
	calls []string
	files []string
	out   map[string]string // by the first word after the program and its -f
	fail  bool
}

func (f *fake) run(_ context.Context, name string, args ...string) ([]byte, error) {
	f.calls = append(f.calls, name+" "+strings.Join(args, " "))
	file := ""
	if len(args) > 1 && args[0] == "-f" {
		data, err := os.ReadFile(args[1])
		if err != nil {
			return nil, err
		}
		file, args = string(data), args[2:]
	}
	f.files = append(f.files, file)
	if f.fail {
		return []byte("PASSWORD=hunter2"), errors.New("exit status 1")
	}
	return []byte(f.out[args[0]]), nil
}

type override struct {
	Services map[string]struct {
		Image       string            `json:"image"`
		Environment map[string]string `json:"environment"`
	} `json:"services"`
}

func TestRestartNamesOnlyItsServices(t *testing.T) {
	f := &fake{}
	c := &Compose{Script: "deploy/compose/dc.sh", Run: f.run, Dir: t.TempDir()}
	err := c.Restart(t.Context(), []Service{
		{Name: "bidder", Image: "dsp-bidder:pgo", Env: map[string]string{"DSP_LAB_RUN_ID": "7", "GOGC": "400", "X": "a$b"}},
		{Name: "lab"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != 1 || !strings.HasPrefix(f.calls[0], "deploy/compose/dc.sh -f /") ||
		!strings.HasSuffix(f.calls[0], " up -d --no-deps --no-build --force-recreate --wait --wait-timeout 180 bidder lab") {
		t.Fatal(f.calls)
	}
	var o override
	if err := json.Unmarshal([]byte(f.files[0]), &o); err != nil {
		t.Fatal(err)
	}
	b := o.Services["bidder"]
	if len(o.Services) != 1 || b.Image != "dsp-bidder:pgo" || len(b.Environment) != 3 ||
		b.Environment["GOGC"] != "400" || b.Environment["X"] != "a$$b" {
		t.Errorf("%+v", o)
	}

	// Without replacements no file is added.
	f.calls, f.files = nil, nil
	if err := c.Restart(t.Context(), []Service{{Name: "bidder"}}); err != nil {
		t.Fatal(err)
	}
	want := "deploy/compose/dc.sh up -d --no-deps --no-build --force-recreate --wait --wait-timeout 180 bidder"
	if !slices.Equal(f.calls, []string{want}) {
		t.Error(f.calls)
	}
}

func TestRunOnceAndLogs(t *testing.T) {
	f := &fake{out: map[string]string{"logs": "line\n"}}
	c := &Compose{Script: "dc", Run: f.run, Dir: t.TempDir()}
	if err := c.RunOnce(t.Context(), Service{Name: "lab-seed"}, []string{"seed", "--seed", "3"}); err != nil {
		t.Fatal(err)
	}
	since := time.Date(2026, 12, 25, 10, 0, 0, 0, time.FixedZone("", 3600))
	out, err := c.Logs(t.Context(), "bidder", since)
	if err != nil || string(out) != "line\n" {
		t.Fatal(string(out), err)
	}
	want := []string{
		"dc --profile tools run --rm -T --no-deps lab-seed seed --seed 3",
		"dc logs --no-color --no-log-prefix --since 2026-12-25T09:00:00Z bidder",
	}
	if !slices.Equal(f.calls, want) {
		t.Error(f.calls)
	}
}

func TestContainers(t *testing.T) {
	f := &fake{out: map[string]string{
		"ps":      "aaa\nbbb\n",
		"inspect": "lab|aaa|dsp-lab:v1|sha256:1|2026-01-01T00:00:00Z|0\nbidder|bbb|dsp-bidder:v2|sha256:2|2026-01-01T00:00:01Z|3\n",
	}}
	c := &Compose{Script: "dc", Run: f.run, Dir: t.TempDir()}
	list, err := c.Containers(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := Container{Service: "bidder", ID: "bbb", Image: "dsp-bidder:v2", ImageID: "sha256:2", Started: "2026-01-01T00:00:01Z", Restart: 3}
	if len(list) != 2 || list[0] != want || list[1].Service != "lab" {
		t.Errorf("%+v", list)
	}
	// Only named fields are asked: the environment holds secrets.
	if !strings.HasPrefix(f.calls[1], "docker inspect --format ") || strings.Contains(f.calls[1], ".Config.Env") {
		t.Error(f.calls[1])
	}
	f.out["ps"] = ""
	if _, err := c.Containers(t.Context()); err == nil {
		t.Error("an empty stand is taken")
	}
}

// A failed command quotes neither its output nor its standard error.
func TestErrorsHoldNoOutput(t *testing.T) {
	f := &fake{fail: true}
	c := &Compose{Script: "dc", Run: f.run, Dir: t.TempDir()}
	err := c.Restart(t.Context(), []Service{{Name: "bidder"}})
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Error(err)
	}
	_, err = Exec(t.Context(), "sh", "-c", "echo hunter2 >&2; exit 3")
	if err == nil || err.Error() != "exit status 3" {
		t.Error(err)
	}
}
