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
	known    string            // bidder_campaigns, "50000" by default
	loaded   bool              // the second answer of the bidder has both
	secrets  string            // the file of secrets; none if "-"
	code     int               // of lab
	env      []string
	version  string // of the tree, "v1" by default
	config   string // what "dc.sh config" prints
	running  string // what docker inspect tells of the running containers
}

// A made-up key of the administrator: it must reach lab by its environment and
// appear nowhere else.
const madeUpKey = "made-up-key-of-the-administrator-0123456789"

// lab runs lab.sh in a copy of its folder with a docker, curl, go and lab that
// only answer and remember. It returns the output, the arguments and variables
// lab got ("" if it did not run) and the exit code. The key must be in no
// argument of a program and not in the output.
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
	reader, err := os.ReadFile("env-value.sh")
	if err != nil {
		t.Fatal(err)
	}
	answer := func(version, campaigns string) string {
		return "printf '%s\\n' 'bidder_snapshot_version " + version + "' 'bidder_campaigns " + campaigns + "'"
	}
	curl := "#!/bin/sh\n" + answer(s.snapshot, cmp.Or(s.known, "50000"))
	if s.loaded {
		curl = "#!/bin/sh\nif [ -e " + root + "/asked ]; then " + answer("5", "7") + "; " +
			"else : >" + root + "/asked; " + answer("5", "0") + "; fi"
	}
	// Only a call that goes past a proxy of the shell is answered.
	curl = strings.Replace(curl, "\n", "\ncase \"$*\" in *\"--noproxy * \"*) ;; *) exit 7 ;; esac\n", 1)
	calls := root + "/calls"
	record := "echo \"$0 $*\" >>" + calls + "\n"
	curl = strings.Replace(curl, "\n", "\n"+record, 1)
	dc := record + "case \"$*\" in\nconfig) cat " + root + "/config ;;\n\"ps -q\") echo all ;;\n"
	docker := record + "case \"$3\" in *HostConfig*) cat " + root + "/running; exit ;; esac\ncase \"$4\" in\n"
	for name, image := range s.images {
		dc += "*\"ps -q " + name + "\") echo " + name + "-id ;;\n"
		docker += name + "-id) echo " + image + " ;;\n"
	}
	program := "#!/bin/sh\n{ echo \"args: $*\"; echo \"exchange: ${DSP_LAB_EXCHANGE_URL-}\"; " +
		"echo \"bidder: ${DSP_LAB_BIDDER_ADMIN_URL-}\"; " +
		"echo \"grpc: ${DSP_LAB_CONTROL_GRPC-}\"; echo \"api: ${DSP_LAB_CONTROL_URL-}\"; " +
		"echo \"admin: ${DSP_LAB_CONTROL_ADMIN_URL-}\"; echo \"key: ${DSP_LAB_CONTROL_KEY-}\"; } >" +
		root + "/ran\nexit " + string(rune('0'+s.code))
	for path, text := range map[string]string{
		filepath.Join(here, "lab.sh"):       string(script),
		filepath.Join(here, "env-value.sh"): string(reader),
		filepath.Join(here, "version.sh"):   "#!/bin/sh\necho " + cmp.Or(s.version, "v1"),
		filepath.Join(root, "config"):       s.config,
		filepath.Join(root, "running"):      s.running,
		filepath.Join(here, "dc.sh"):        "#!/bin/sh\n" + dc + "esac",
		filepath.Join(bin, "docker"):        "#!/bin/sh\n" + docker + "esac",
		filepath.Join(bin, "curl"):          curl,
		filepath.Join(bin, "sleep"):         "#!/bin/sh",
		// "go build -o bin/lab ./lab"
		filepath.Join(bin, "go"): "#!/bin/sh\n" + record + "[ -z \"${DSP_LAB_CONTROL_KEY-}\" ] || " +
			"echo 'the builder has the key' >>" + calls + "\ncp " + filepath.Join(bin, "program") + " \"$3\"",
		filepath.Join(bin, "program"): program,
	} {
		if err := os.WriteFile(path, []byte(text+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	secrets := filepath.Join(root, "secrets")
	if s.secrets != "-" {
		text := cmp.Or(s.secrets, "OTHER=1\nCONTROL_ADMIN_KEY="+madeUpKey+"\n")
		if err := os.WriteFile(secrets, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", filepath.Join(here, "lab.sh"), command)
	cmd.Env = []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "ENV_FILE=" + secrets}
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
	made, err := os.ReadFile(filepath.Join(root, "calls"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	args, _, _ := strings.Cut(string(got), "\n")
	for where, text := range map[string]string{
		"the output": string(output), "the arguments of a program": string(made), "the arguments of lab": args,
	} {
		if strings.Contains(text, madeUpKey) || strings.Contains(text, "has the key") {
			t.Errorf("the key is in %s:\n%s", where, text)
		}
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
		images: map[string]string{
			"bidder": "dsp-bidder:v1", "control": "dsp-control:v1", "lab": "dsp-lab:v1",
		},
		snapshot: "1.798e+12", env: env,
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
	s.images = map[string]string{
		"bidder": "dsp-bidder:v1-dirty", "control": "dsp-control:v1-dirty", "lab": "dsp-lab:v1-dirty",
	}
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
		"old lab":    {func(s *stand) { s.images["lab"] = "dsp-lab:v1-dirty" }, "make deploy SVC=lab"},
		"no control": {func(s *stand) { delete(s.images, "control") }, "control does not run"},
		"old control": {
			func(s *stand) { s.images["control"] = "dsp-control:v0" },
			"control runs dsp-control:v0, and the tree is v1: first make up, or make deploy SVC=control",
		},
		"no snapshot": {
			func(s *stand) { s.snapshot, s.env = "0", append(s.env, "SNAPSHOT_WAIT=3") },
			"the bidder has no snapshot: first make seed",
		},
		// A new stand: control writes an empty snapshot before the seed.
		"an empty snapshot": {
			func(s *stand) { s.known, s.env = "0", append(s.env, "SNAPSHOT_WAIT=3") },
			"the bidder has no campaigns: first make seed",
		},
	} {
		s := upStand("S=smoke")
		c.change(&s)
		out, ran, code := lab(t, "run", s)
		if code != 1 || ran != "" || !strings.Contains(out, c.want) {
			t.Errorf("%s: code %d, ran %q: %s", name, code, ran, out)
		}
	}
	// The bidder knows the campaigns a few seconds after "make seed".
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

// lab on the computer is told where control is and gets its key, from the file
// of secrets or from the shell; "make seed" needs no scenario, no image of the
// tree and no snapshot in the bidder.
func TestLabControl(t *testing.T) {
	const defaults = "grpc: 127.0.0.1:18081\napi: http://127.0.0.1:18080\nadmin: http://127.0.0.1:19092\n" +
		"key: " + madeUpKey + "\n"
	seed := upStand()
	seed.images, seed.snapshot = map[string]string{"control": "dsp-control:old"}, "0"
	out, ran, code := lab(t, "seed", seed)
	if code != 0 || !strings.HasPrefix(ran, "args: seed\n") || !strings.HasSuffix(ran, defaults) {
		t.Errorf("seed: code %d, ran %q: %s", code, ran, out)
	}
	for _, command := range []string{"run", "ab"} {
		if out, ran, code := lab(t, command, upStand("S=smoke")); code != 0 || !strings.HasSuffix(ran, defaults) {
			t.Errorf("%s: code %d, ran %q: %s", command, code, ran, out)
		}
	}
	seed.code = 4
	if _, ran, code := lab(t, "seed", seed); code != 4 || ran == "" {
		t.Errorf("exit code of lab seed: %d", code)
	}

	ports := upStand("CONTROL_API_PORT=1", "CONTROL_GRPC_PORT=2", "CONTROL_ADMIN_PORT=3")
	if _, ran, _ := lab(t, "seed", ports); !strings.Contains(ran,
		"grpc: 127.0.0.1:2\napi: http://127.0.0.1:1\nadmin: http://127.0.0.1:3\n") {
		t.Errorf("ports: %q", ran)
	}
	// Addresses and a key of the shell are taken as they are, without the file.
	own := upStand("DSP_LAB_CONTROL_GRPC=a:1", "DSP_LAB_CONTROL_URL=http://b:2",
		"DSP_LAB_CONTROL_ADMIN_URL=http://c:3", "DSP_LAB_CONTROL_KEY="+madeUpKey)
	own.secrets = "-"
	if out, ran, code := lab(t, "seed", own); code != 0 ||
		!strings.Contains(ran, "grpc: a:1\napi: http://b:2\nadmin: http://c:3\nkey: "+madeUpKey+"\n") {
		t.Errorf("of the shell: code %d, ran %q: %s", code, ran, out)
	}

	// The forms of a line that Compose takes (TestEnvValue has them all); the
	// last one wins.
	for name, text := range map[string]string{
		"quoted": "CONTROL_ADMIN_KEY=\"" + madeUpKey + "\"\n", "single": "CONTROL_ADMIN_KEY='" + madeUpKey + "'\n",
		"export":             "  export CONTROL_ADMIN_KEY = " + madeUpKey + "  \r\n",
		"comment":            "CONTROL_ADMIN_KEY=" + madeUpKey + " # mine\n",
		"quoted and comment": "CONTROL_ADMIN_KEY=\"" + madeUpKey + "\" # mine\n",
		"twice":              "CONTROL_ADMIN_KEY=older-value\n# CONTROL_ADMIN_KEY=commented\nCONTROL_ADMIN_KEY=" + madeUpKey + "\n",
	} {
		s := upStand()
		s.secrets = text
		if out, ran, code := lab(t, "seed", s); code != 0 || !strings.HasSuffix(ran, "key: "+madeUpKey+"\n") {
			t.Errorf("%s: code %d, ran %q: %s", name, code, ran, out)
		}
	}

	for name, c := range map[string]struct {
		change func(*stand)
		want   string
	}{
		"no file":    {func(s *stand) { s.secrets = "-" }, "no file of secrets"},
		"no key":     {func(s *stand) { s.secrets = "OTHER=1\n" }, "no value of CONTROL_ADMIN_KEY in"},
		"empty key":  {func(s *stand) { s.secrets = "CONTROL_ADMIN_KEY=\n" }, "no value of CONTROL_ADMIN_KEY in"},
		"no control": {func(s *stand) { delete(s.images, "control") }, "control does not run"},
	} {
		s := upStand()
		c.change(&s)
		if out, ran, code := lab(t, "seed", s); code != 1 || ran != "" || !strings.Contains(out, c.want) {
			t.Errorf("%s: code %d, ran %q: %s", name, code, ran, out)
		}
	}
	if out, ran, code := lab(t, "verify", upStand("S=smoke")); code != 1 || ran != "" || !strings.Contains(out, "usage") {
		t.Errorf("another command: code %d: %s", code, out)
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
