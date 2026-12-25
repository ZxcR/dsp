package compose_test

import (
	"cmp"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type stand struct {
	images   map[string]string // by the service; no container without one
	snapshot string            // bidder_snapshot_version
	loaded   bool              // the second answer of the bidder has one
	code     int               // of lab
	env      []string
	version  string // of the tree, "v1" by default
	config   string // what "dc.sh config" prints
	running  string // what docker inspect tells of the running containers
}

// lab runs lab.sh in a copy of its folder with a docker, curl, go and lab that
// only answer and remember. It returns the output, the arguments and variables
// lab got ("" if it did not run) and the exit code.
func lab(t *testing.T, command string, s stand) (out, ran string, code int) {
	t.Helper()
	root := t.TempDir()
	here := filepath.Join(root, "deploy", "compose")
	bin := filepath.Join(root, "fake")
	for _, dir := range []string{here, bin, filepath.Join(root, "bin")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	script, err := os.ReadFile("lab.sh")
	if err != nil {
		t.Fatal(err)
	}
	curl := "#!/bin/sh\necho 'bidder_snapshot_version " + s.snapshot + "'"
	if s.loaded {
		curl = "#!/bin/sh\nif [ -e " + root + "/asked ]; then echo 'bidder_snapshot_version 5'; " +
			"else : >" + root + "/asked; echo 'bidder_snapshot_version 0'; fi"
	}
	// Only a call that goes past a proxy of the shell is answered.
	curl = strings.Replace(curl, "\n", "\ncase \"$*\" in *\"--noproxy * \"*) ;; *) exit 7 ;; esac\n", 1)
	dc := "case \"$*\" in\nconfig) cat " + root + "/config ;;\n\"ps -q\") echo all ;;\n"
	docker := "case \"$3\" in *HostConfig*) cat " + root + "/running; exit ;; esac\ncase \"$4\" in\n"
	for name, image := range s.images {
		dc += "*\"ps -q " + name + "\") echo " + name + "-id ;;\n"
		docker += name + "-id) echo " + image + " ;;\n"
	}
	program := "#!/bin/sh\n{ echo \"args: $*\"; echo \"exchange: ${DSP_LAB_EXCHANGE_URL-}\"; " +
		"echo \"bidder: ${DSP_LAB_BIDDER_ADMIN_URL-}\"; } >" + root + "/ran\nexit " + string(rune('0'+s.code))
	for path, text := range map[string]string{
		filepath.Join(here, "lab.sh"):     string(script),
		filepath.Join(here, "version.sh"): "#!/bin/sh\necho " + cmp.Or(s.version, "v1"),
		filepath.Join(root, "config"):     s.config,
		filepath.Join(root, "running"):    s.running,
		filepath.Join(here, "dc.sh"):      "#!/bin/sh\n" + dc + "esac",
		filepath.Join(bin, "docker"):      "#!/bin/sh\n" + docker + "esac",
		filepath.Join(bin, "curl"):        curl,
		filepath.Join(bin, "sleep"):       "#!/bin/sh",
		// "go build -o bin/lab ./lab"
		filepath.Join(bin, "go"):      "#!/bin/sh\ncp " + filepath.Join(bin, "program") + " \"$3\"",
		filepath.Join(bin, "program"): program,
	} {
		if err := os.WriteFile(path, []byte(text+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", filepath.Join(here, "lab.sh"), command)
	cmd.Env = []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH")}
	cmd.Env = append(cmd.Env, s.env...)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, "ran"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(output), string(got), code
}

// The settings of a stand of 8 GB, as Compose and Docker print them.
const (
	config = `name: dsp-lab
services:
  bidder:
    cpuset: 0-1
    environment:
      DSP_OBS_PYROSCOPE_URL: http://pyroscope:4040
      DSP_TOKEN_KEYS: not-to-be-printed
    mem_limit: "1073741824"
  tracker:
    mem_limit: "134217728"
networks:
  app:
    name: dsp-lab_app`
	running = `@bidder 1073741824 0-1
DSP_TOKEN_KEYS=not-to-be-printed
DSP_OBS_PYROSCOPE_URL=http://pyroscope:4040
@tracker 134217728 
PATH=/bin
@grafana 1 7`
)

func upStand(env ...string) stand {
	return stand{
		images: map[string]string{"bidder": "dsp-bidder:v1", "lab": "dsp-lab:v1"}, snapshot: "17", env: env,
		config: config, running: running,
	}
}

// lab makes services anew with the settings of the call: a stand started with
// other ones is not measured, and nothing is run.
func TestLabSettings(t *testing.T) {
	for name, c := range map[string]struct{ old, new, want string }{
		"limits of another set": {"@tracker 134217728", "@tracker 268435456", `tracker: the memory limit in bytes is "268435456", and this call gives "134217728"`},
		"other cores":           {"1073741824 0-1", "1073741824 0-3", `bidder: the set of cores is "0-3", and this call gives "0-1"`},
		"not pinned":            {"1073741824 0-1", "1073741824 ", `bidder: the set of cores is "", and this call gives "0-1"`},
		"started with OBS=0": {
			"DSP_OBS_PYROSCOPE_URL=http://pyroscope:4040", "DSP_OBS_PYROSCOPE_URL=",
			`bidder: the address of Pyroscope is "", and this call gives "http://pyroscope:4040"`,
		},
	} {
		s := upStand("S=smoke")
		if !strings.Contains(s.running, c.old) {
			t.Fatalf("%s: no %q", name, c.old)
		}
		s.running = strings.Replace(s.running, c.old, c.new, 1)
		out, ran, code := lab(t, "run", s)
		if code != 1 || ran != "" || !strings.Contains(out, c.want) || !strings.Contains(out, "LIMITS and OBS of make up") {
			t.Errorf("%s: code %d, ran %q: %s", name, code, ran, out)
		}
		if strings.Contains(out, "not-to-be-printed") {
			t.Errorf("%s: a secret is printed: %s", name, out)
		}
	}
	// The other way round: this call has OBS=0, the stand has not.
	s := upStand("S=smoke")
	s.config = strings.Replace(s.config, "http://pyroscope:4040", `""`, 1)
	if out, ran, code := lab(t, "ab", s); code != 1 || ran != "" || !strings.Contains(out, `this call gives ""`) {
		t.Errorf("OBS=0 of the call: code %d, ran %q: %s", code, ran, out)
	}
}

// The tag of a changed tree is the same after one more change: the run goes on,
// and says so.
func TestLabDirtyTree(t *testing.T) {
	s := upStand("S=smoke")
	s.version = "v1-dirty"
	s.images = map[string]string{"bidder": "dsp-bidder:v1-dirty", "lab": "dsp-lab:v1-dirty"}
	out, ran, code := lab(t, "run", s)
	if code != 0 || ran == "" || !strings.Contains(out, "WARNING: the tree has uncommitted changes") {
		t.Errorf("a changed tree: code %d: %s", code, out)
	}
	if out, _, _ := lab(t, "run", upStand("S=smoke")); strings.Contains(out, "WARNING") {
		t.Errorf("a clean tree: %s", out)
	}
}

// The variables of TZ 9.3 reach lab run and lab ab as their arguments.
func TestLabArguments(t *testing.T) {
	for name, c := range map[string]struct {
		command string
		env     []string
		want    string
	}{
		"bare": {"run", []string{"S=smoke"}, "args: run smoke\n"},
		"all": {
			"run", []string{"S=steady", "RPS=2000", "DURATION=3m", "SEED=7", "SET=a.b=1  c.d=*", "ALLOW_UNPINNED=1", "PAIRS=3", "VARIANT=x=1"},
			"args: run steady --rps 2000 --duration 3m --seed 7 --set a.b=1 --set c.d=* --allow-unpinned\n",
		},
		"ab": {
			"ab", []string{"S=steady", "PAIRS=3", "VARIANT=env.bidder.GOGC=400 bidder.top_k=10"},
			"args: ab steady --pairs 3 --variant env.bidder.GOGC=400 --variant bidder.top_k=10\n",
		},
	} {
		out, ran, code := lab(t, c.command, upStand(c.env...))
		if code != 0 || !strings.HasPrefix(ran, c.want) || !strings.Contains(ran, "exchange: \n") {
			t.Errorf("%s: code %d, %q: %s", name, code, ran, out)
		}
	}
	// Other ports of "make up" are told to lab run.
	_, ran, _ := lab(t, "run", upStand("S=smoke", "LAB_PORT=1111", "BIDDER_ADMIN_PORT=2222"))
	if !strings.Contains(ran, "exchange: http://127.0.0.1:1111\nbidder: http://127.0.0.1:2222\n") {
		t.Errorf("ports: %q", ran)
	}
}

// A stand that is not ready for a run is told, and lab is not started. The exit
// code of lab is that of the script.
func TestLabStand(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*stand)
		want   string
	}{
		"no scenario": {func(s *stand) { s.env = nil }, "S=<scenario"},
		"not up":      {func(s *stand) { delete(s.images, "bidder") }, "the stand is not up (bidder does not run): make up"},
		"old bidder": {
			func(s *stand) { s.images["bidder"] = "dsp-bidder:v0" },
			"bidder runs dsp-bidder:v0, and the tree is v1: first make up, or make deploy SVC=bidder",
		},
		"old lab": {func(s *stand) { s.images["lab"] = "dsp-lab:v1-dirty" }, "make deploy SVC=lab"},
		"no snapshot": {
			func(s *stand) { s.snapshot, s.env = "0", append(s.env, "SNAPSHOT_WAIT=3") },
			"no snapshot of campaigns: first make seed",
		},
	} {
		s := upStand("S=smoke")
		c.change(&s)
		out, ran, code := lab(t, "run", s)
		if code != 1 || ran != "" || !strings.Contains(out, c.want) {
			t.Errorf("%s: code %d, ran %q: %s", name, code, ran, out)
		}
	}
	// The bidder loads a new snapshot a few seconds after "make seed".
	just := upStand("S=smoke")
	just.loaded = true
	if out, ran, code := lab(t, "run", just); code != 0 || ran == "" {
		t.Errorf("a snapshot that is being loaded: code %d: %s", code, out)
	}
	s := upStand("S=smoke")
	s.code = 3
	if out, ran, code := lab(t, "run", s); code != 3 || ran == "" {
		t.Errorf("exit code of lab: %d: %s", code, out)
	}
}

// make e2e is the whole way of TZ 9.3, and make run builds no image.
func TestTargetsOfRuns(t *testing.T) {
	if _, err := os.ReadFile("../../Makefile"); err != nil {
		t.Fatal(err)
	}
	dryRun := func(args ...string) string {
		cmd := exec.Command("make", append([]string{"-n", "--no-print-directory", "-C", "../.."}, args...)...)
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=", "MAKELEVEL=")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n %v: %v: %s", args, err, out)
		}
		return string(out)
	}
	for _, target := range []string{"run", "ab"} {
		if out := dryRun(target); out != "exec sh deploy/compose/lab.sh "+target+"\n" {
			t.Errorf("make %s: %q", target, out)
		}
	}
	// The four steps in their order; what the caller gave to e2e does not
	// change its run.
	out := dryRun("e2e", "S=steady", "RPS=9")
	at := 0
	for _, step := range []string{"up", "migrate", "seed", "run S=smoke ALLOW_UNPINNED=1 RPS= DURATION= SEED= SET="} {
		part := "--no-print-directory " + step + "\n"
		i := strings.Index(out[at:], part)
		if i < 0 {
			t.Fatalf("make e2e: no %q in order:\n%s", part, out)
		}
		at += i + len(part)
	}
}
