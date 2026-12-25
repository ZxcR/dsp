package orch

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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
		PullPolicy  string            `json:"pull_policy"`
		Environment map[string]string `json:"environment"`
		Labels      map[string]string `json:"labels"`
	} `json:"services"`
}

func TestRestartNamesOnlyItsServices(t *testing.T) {
	f := &fake{}
	c := &Compose{Script: "deploy/compose/dc.sh", Run: f.run, Dir: t.TempDir()}
	err := c.Restart(t.Context(), []Service{
		{Name: "bidder", Image: "dsp-bidder:pgo", Env: map[string]string{"DSP_LAB_RUN_ID": "7", "GOGC": "400", "X": "a$b"}, Mark: "7"},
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
	// Nothing is ever pulled, for a service without replacements either.
	if b.PullPolicy != "never" || o.Services["lab"].PullPolicy != "never" || o.Services["lab"].Image != "" {
		t.Errorf("%+v", o)
	}
	if len(o.Services) != 2 || b.Image != "dsp-bidder:pgo" || len(b.Environment) != 3 ||
		b.Environment["GOGC"] != "400" || b.Environment["X"] != "a$$b" || b.Labels["dsp.lab.mark"] != "7" {
		t.Errorf("%+v", o)
	}

}

func TestRunOnceAndLogs(t *testing.T) {
	f := &fake{out: map[string]string{"logs": "line\n", "--profile": "", "image": "sha256:abc\n"}}
	dir := t.TempDir()
	c := &Compose{Script: "dc", Run: f.run, Dir: dir}
	if err := c.RunOnce(t.Context(), Service{Name: "lab-seed"}, []string{"seed", "--seed", "3"}); err != nil {
		t.Fatal(err)
	}
	var o override
	if err := json.Unmarshal([]byte(f.files[0]), &o); err != nil || o.Services["lab-seed"].PullPolicy != "never" {
		t.Error(err, f.files[0])
	}
	since := time.Date(2026, 12, 25, 10, 0, 0, 0, time.FixedZone("", 3600))
	out, err := c.Logs(t.Context(), "bidder", since)
	if err != nil || string(out) != "line\n" {
		t.Fatal(string(out), err)
	}
	id, err := c.ImageID(t.Context(), "dsp-bidder:v1")
	if err != nil || id != "sha256:abc" {
		t.Fatal(id, err)
	}
	want := []string{
		"dc -f " + filepath.Join(dir, "override.yaml") + " --profile tools run --rm -T --no-deps lab-seed seed --seed 3",
		"dc logs --no-color --no-log-prefix --since 2026-12-25T09:00:00Z bidder",
		"docker image inspect --format {{.Id}} dsp-bidder:v1",
	}
	if !slices.Equal(f.calls, want) {
		t.Error(f.calls)
	}
	f.fail = true
	if _, err := c.ImageID(t.Context(), "dsp-bidder:gone"); err == nil || !strings.Contains(err.Error(), "no image dsp-bidder:gone") {
		t.Error(err)
	}
}

func TestContainers(t *testing.T) {
	f := &fake{out: map[string]string{
		"ps":      "aaa\nbbb\n",
		"inspect": "lab|aaa|dsp-lab:v1|sha256:1|2026-01-01T00:00:00Z|0|\nbidder|bbb|dsp-bidder:v2|sha256:2|2026-01-01T00:00:01Z|3|9\n",
	}}
	c := &Compose{Script: "dc", Run: f.run, Dir: t.TempDir()}
	list, err := c.Containers(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := Container{Service: "bidder", ID: "bbb", Image: "dsp-bidder:v2", ImageID: "sha256:2", Started: "2026-01-01T00:00:01Z", Restart: 3, Mark: "9"}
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

// A cancelled command ends with its whole group, also one whose child holds the
// output.
func TestExecIsCancelled(t *testing.T) {
	old := killWait
	killWait = 100 * time.Millisecond
	defer func() { killWait = old }()
	ctx, cancel := context.WithCancel(t.Context())
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = read.Close() }()
	done := make(chan error, 1)
	go func() {
		// The child keeps the pipe open for as long as it lives.
		pipe := fmt.Sprintf("/proc/%d/fd/%d", os.Getpid(), write.Fd())
		_, err := Exec(ctx, "sh", "-c", "sleep 600 > "+pipe+" & echo started > "+pipe+"; wait")
		done <- err
	}()
	lines := bufio.NewReader(read)
	if _, err := lines.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	if err := write.Close(); err != nil {
		t.Error(err)
	}
	// The end of the pipe: the child is gone too. The deadline only keeps a
	// broken Exec from hanging the test.
	if err := read.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(lines); err != nil {
		t.Error("the child lives on:", err)
	}
}
