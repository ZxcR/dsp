package compose_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakeDocker runs dc.sh with a docker that prints what it was given.
func fakeDocker(t *testing.T, secrets string, shell ...string) (string, error) {
	t.Helper()
	return fakeCompose(t, secrets, []string{"config"}, shell...)
}

// fakeCompose is fakeDocker with a command of compose of its own.
func fakeCompose(t *testing.T, secrets string, args []string, shell ...string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\n[ \"$1\" != info ] || { echo \"${FAKE_NCPU-20}\"; exit 0; }\necho \"args: $*\"\necho \"keys: ${DSP_TOKEN_KEYS-unset}\"\necho \"redis: ${REDIS_LAB_PASSWORD-unset}\"\necho \"cpuset: ${CPUSET_BIDDER-unset}\"\necho \"pyroscope: ${PYROSCOPE_URL-unset}\"\n"
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "secrets")
	if err := os.WriteFile(file, []byte(secrets), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", append([]string{"dc.sh"}, args...)...)
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"ENV_FILE="+file, "LIMITS=8gb", "IMAGE_VERSION=test", "DC_PROJECT=")
	cmd.Env = append(cmd.Env, shell...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// Compose prefers the shell to an env file: dc.sh takes the names of the file
// out of the shell.
func TestShellDoesNotReplaceSecrets(t *testing.T) {
	out, err := fakeDocker(t, "# comment\nDSP_TOKEN_KEYS=1:aa\n  export REDIS_LAB_PASSWORD = bb\n",
		"DSP_TOKEN_KEYS=1:from-shell", "REDIS_LAB_PASSWORD=from-shell")
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, want := range []string{"keys: unset", "redis: unset", "-p dsp-lab ", "--env-file"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in %s", want, out)
		}
	}
}

// The checks use a project of their own, and no other name is accepted.
func TestProjectOfDc(t *testing.T) {
	out, err := fakeDocker(t, "", "DC_PROJECT=dsp-lab-check", "COMPOSE_PROJECT_NAME=other")
	if err != nil || !strings.Contains(out, "-p dsp-lab-check ") {
		t.Errorf("%v: %s", err, out)
	}
	out, err = fakeDocker(t, "", "DC_PROJECT=dsp")
	if err == nil || !strings.Contains(out, "DC_PROJECT must be") {
		t.Errorf("another project was accepted: %v: %s", err, out)
	}
}

// Docker refuses cores it does not have: a small machine gets no sets of cores,
// one of 8 keeps those of TZ 9.1 and one of 12 gives lab more, for both projects. The shell replaces
// neither.
func TestCoresByMachine(t *testing.T) {
	for _, project := range []string{"dsp-lab", "dsp-lab-check"} {
		for ncpu, file := range map[string]string{
			"2": "cpus-free.env", "4": "cpus-free.env", "7": "cpus-free.env",
			"8": "cpus-pinned.env", "11": "cpus-pinned.env",
			"12": "cpus-wide.env", "20": "cpus-wide.env",
		} {
			out, err := fakeDocker(t, "", "FAKE_NCPU="+ncpu, "DC_PROJECT="+project, "CPUSET_BIDDER=30-31")
			if err != nil || !strings.Contains(out, "/"+file+" ") || strings.Count(out, "/cpus-") != 1 ||
				!strings.Contains(out, "cpuset: unset") {
				t.Errorf("%s, %s cores: want %s: %v: %s", project, ncpu, file, err, out)
			}
		}
	}
	// A guess would start a small machine with sets it cannot have.
	for _, answer := range []string{"", "0", "many"} {
		out, err := fakeDocker(t, "", "FAKE_NCPU="+answer)
		if err == nil || !strings.Contains(out, "number of cores") || strings.Contains(out, "args:") {
			t.Errorf("answer %q: %v: %s", answer, err, out)
		}
	}
}

// A small machine is told that nothing is pinned, by the commands that start
// containers only: check-storage.sh compares what "exec" prints, errors included.
func TestSmallMachineWarns(t *testing.T) {
	const warning = "not pinned to cores"
	for command, warns := range map[string]bool{
		"up -d": true, "run --rm x migrate": true, "--profile obs --profile tools up": true,
		"--profile tools run --rm kafkactl health": true,
		"exec -T redis redis-cli ping":             false, "exec -T clickhouse run up": false, "ps -q up": false,
		"config --services": false, "--profile obs --profile lease down -v": false, "build -q lab": false,
	} {
		for ncpu, small := range map[string]bool{"2": true, "20": false} {
			out, err := fakeCompose(t, "", strings.Fields(command), "FAKE_NCPU="+ncpu)
			want := 0
			if warns && small {
				want = 1
			}
			if err != nil || strings.Count(out, warning) != want {
				t.Errorf("%s on %s cores: want %d warnings: %v: %s", command, ncpu, want, err, out)
			}
		}
	}
}

// OBS=0 leaves Pyroscope out, and then the programs get no address of it.
func TestProfilesByObs(t *testing.T) {
	for obs, want := range map[string]string{"": "http://pyroscope:4040", "1": "http://pyroscope:4040", "0": ""} {
		out, err := fakeDocker(t, "", "OBS="+obs, "PYROSCOPE_URL=http://from-shell")
		if err != nil || !strings.Contains(out, "pyroscope: "+want+"\n") {
			t.Errorf("OBS=%q: want %q: %v: %s", obs, want, err, out)
		}
	}
}

// "make seed" is lab seed on the computer, and its exit code is that of make.
// "make up" applies the migrations of control before it waits for it: control is
// ready only with its database migrated.
func TestSeedAndUpTargets(t *testing.T) {
	if _, err := os.ReadFile("../../Makefile"); err != nil {
		t.Fatal(err)
	}
	dryRun := func(target string) string {
		cmd := exec.Command("make", "-n", "--no-print-directory", "-C", "../..", target)
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=", "MAKELEVEL=", "OBS=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return string(out)
	}
	if out := dryRun("seed"); out != "exec sh deploy/compose/lab.sh seed\n" {
		t.Errorf("make seed: %q", out)
	}
	up := dryRun("up")
	at := 0
	for _, step := range []string{
		"build $s || exit 1", " up -d --no-build --wait --wait-timeout 180 kafka postgres\n", "kafkactl topics\n",
		" run --rm -T --no-deps control migrate\n", "--profile obs up -d --no-build --wait --wait-timeout 180\n",
	} {
		i := strings.Index(up[at:], step)
		if i < 0 {
			t.Fatalf("make up: no %q in order:\n%s", step, up)
		}
		at += i + len(step)
	}
}

// TZ 12: a target of a later stage says so and fails.
func TestTargetsOfLaterStages(t *testing.T) {
	for target, stage := range map[string]string{
		"kind-e2e": "8", "cluster-up": "8", "cluster-down": "8",
	} {
		out, err := exec.Command("make", "--no-print-directory", "-C", "../..", target).CombinedOutput()
		if err == nil || !strings.Contains(string(out), "make "+target+" появится на этапе "+stage+"\n") {
			t.Errorf("%s: %v: %s", target, err, out)
		}
	}
}

// The test of the leases empties its database: its Redis is reachable from
// nowhere and reaches nothing.
func TestLeaseRedisIsAlone(t *testing.T) {
	data, err := os.ReadFile("compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "\n  lease: {internal: true}\n") {
		t.Error("the network lease is not internal")
	}
}

// The steps of check and of boundaries: a step that is left out fails here. The
// files are read by the test itself, so that go test does not keep an old
// result.
func TestStepsOfChecks(t *testing.T) {
	if _, err := os.ReadFile("../../Makefile"); err != nil {
		t.Fatal(err)
	}
	dryRun := func(target string) string {
		cmd := exec.Command("make", "-n", "--no-print-directory", "-C", "../..", target)
		// Not the flags of the make that runs this test.
		cmd.Env = append(os.Environ(), "MAKEFLAGS=", "MFLAGS=", "MAKELEVEL=", "SVC=", "STORES=")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n %s: %v: %s", target, err, out)
		}
		return string(out)
	}
	steps := func(names ...string) []string {
		for i, name := range names {
			names[i] = "--no-print-directory " + name + "\n"
		}
		return names
	}
	for target, want := range map[string][]string{
		"check":      steps("fmt", "vet", "lint", "lint-ci", "test-race", "test-tools", "fuzz", "vuln", "boundaries"),
		"boundaries": steps("boundaries-imports", "boundaries-db", "boundaries-buf-lint", "boundaries-buf-breaking"),
		"lint":       steps("lint-go", "lint-own"),
		// And what the steps run.
		"fmt":                     {"sh tools/fmt.sh"},
		"vet":                     {"go vet"},
		"lint-go":                 {"sh tools/lint.sh\n"},
		"lint-own":                {"go -C tools/repocheck run . -root ../.."},
		"lint-ci":                 {"sh tools/actionlint.sh\n"},
		"test-race":               {"go test -race"},
		"test-tools":              {"go -C tools/repocheck test"},
		"fuzz":                    {"sh tools/fuzz.sh"}, // the targets: TestFuzzTargetsByProgram
		"vuln":                    {"sh tools/vuln.sh"},
		"boundaries-imports":      {"go build ./...", "tools/lint.sh --enable-only depguard", "lint-own"},
		"boundaries-db":           {"deploy/compose/boundaries-db.sh \n"},
		"boundaries-buf-lint":     {"buf lint"},
		"boundaries-buf-breaking": {"sh tools/buf-breaking.sh"},
		// And the targets that only CI and the owner call.
		"access":        {"deploy/compose/check-access.sh\n"},
		"migrate-check": {"deploy/compose/migrate-check.sh\n"},
		"diag":          {"deploy/compose/diag.sh\n"},
		"build-cache":   {"deploy/compose/build-cache.sh"},
		"down":          {"down --remove-orphans \n"},
	} {
		out := dryRun(target)
		for _, part := range want {
			if !strings.Contains(out, part) {
				t.Errorf("make %s does not run %q:\n%s", target, part, out)
			}
		}
	}
}

// Several fuzz targets: one that fails, or that does not exist, fails the whole
// step, and the output of each is printed.
func TestFuzzScript(t *testing.T) {
	dir := t.TempDir()
	// A go that passes, fails or finds no target, by the name of the package.
	script := "#!/bin/sh\nfor a; do last=$a; done\ncase $last in\n./ok*) echo 'fuzz: elapsed: 1s';;\n" +
		"./bad) echo 'fuzz: elapsed: 1s'; echo boom; exit 1;;\n./none) echo 'no fuzz tests to fuzz';;\nesac\n"
	if err := os.WriteFile(filepath.Join(dir, "go"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		args []string
		ok   bool
		want []string
	}{
		{[]string{"ok1:A", "ok2:B"}, true, []string{"== ok1 A", "== ok2 B"}},
		{[]string{"bad:A", "ok1:B"}, false, []string{"boom", "== ok1 B"}},
		{[]string{"ok1:A", "bad:B"}, false, []string{"boom"}},
		{[]string{"ok1:A", "none:B"}, false, []string{"B did not run"}},
		{nil, false, []string{"usage"}},
	} {
		cmd := exec.Command("sh", append([]string{"tools/fuzz.sh"}, c.args...)...)
		cmd.Dir = "../.."
		cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		if (err == nil) != c.ok {
			t.Errorf("%v: %v: %s", c.args, err, out)
		}
		for _, want := range c.want {
			if !strings.Contains(string(out), want) {
				t.Errorf("%v: no %q in %s", c.args, want, out)
			}
		}
	}
}

// A signal to the script alone, as from timeout or a closed terminal, ends every
// process it has started, also those that go test started, and removes its files.
func TestFuzzScriptStops(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT} {
		for _, targets := range [][]string{{"p1:A"}, {"p1:A", "p2:B"}} {
			t.Run(fmt.Sprintf("%v of %d", sig, len(targets)), func(t *testing.T) {
				dir, tmp := t.TempDir(), t.TempDir()
				// A go with a test binary of its own, as the real one.
				script := "#!/bin/sh\nsleep 60 &\necho $$ $! >&3\nwait\n"
				if err := os.WriteFile(filepath.Join(dir, "go"), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
				// Every process inherits the pipe, so it ends when the last of them has.
				alive, inherited, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = alive.Close() }()
				cmd := exec.Command("sh", append([]string{"tools/fuzz.sh"}, targets...)...)
				cmd.Dir = "../.."
				cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "TMPDIR="+tmp)
				cmd.ExtraFiles = []*os.File{inherited} // descriptor 3
				err = cmd.Start()
				_ = inherited.Close()
				if err != nil {
					t.Fatal(err)
				}
				if err := alive.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
					t.Fatal(err)
				}
				lines := bufio.NewReader(alive)
				for range targets {
					var pids [2]int
					if _, err := fmt.Fscanln(lines, &pids[0], &pids[1]); err != nil {
						_ = cmd.Process.Kill()
						t.Fatalf("the targets did not start: %v", err)
					}
					defer func() {
						if t.Failed() {
							_ = syscall.Kill(pids[0], syscall.SIGKILL)
							_ = syscall.Kill(pids[1], syscall.SIGKILL)
						}
					}()
				}
				if err := cmd.Process.Signal(sig); err != nil {
					t.Fatal(err)
				}
				if _, err := io.Copy(io.Discard, lines); err != nil {
					_ = cmd.Process.Kill()
					t.Errorf("a process still runs: %v", err)
				}
				if err := cmd.Wait(); err == nil {
					t.Error("the stopped script reports success")
				}
				if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
					t.Errorf("left in TMPDIR: %v, %v", left, err)
				}
			})
		}
	}
}

// A signal that comes when go test has already passed fails the step too, or
// make would go on after Ctrl+C.
func TestFuzzScriptStopsAfterTheRun(t *testing.T) {
	dir := t.TempDir()
	// The first cat is that of the log: it signals the script, its parent.
	for name, script := range map[string]string{
		"go":  "#!/bin/sh\necho 'fuzz: elapsed: 1s'\n",
		"cat": "#!/bin/sh\nkill -TERM $PPID\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", "tools/fuzz.sh", "p1:A")
	cmd.Dir = "../.."
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Errorf("the stopped script reports success: %s", out)
	}
}

// Which fuzz targets "make fuzz" runs for SVC, seen from what it runs: a go
// that lists packages for real and only reports the targets it is asked to fuzz.
func TestFuzzTargetsByProgram(t *testing.T) {
	real, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	script := "#!/bin/sh\n[ \"$1\" != test ] || { echo 'fuzz: elapsed: 1s'; exit 0; }\nexec '" + real + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(dir, "go"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	targets := []string{"platform/token FuzzOpenToken", "services/bidder/internal/openrtb FuzzParseRequest"}
	// lab may import neither package (.golangci.yml).
	for svc, want := range map[string]bool{"": true, "bidder": true, "lab": false} {
		cmd := exec.Command("make", "--no-print-directory", "-C", "../..", "fuzz")
		cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
			"MAKEFLAGS=", "MFLAGS=", "MAKELEVEL=", "SVC="+svc)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("SVC=%s: %v: %s", svc, err, out)
		}
		for _, target := range targets {
			if strings.Contains(string(out), "== "+target+"\n") != want {
				t.Errorf("SVC=%s: %s must run: %v:\n%s", svc, target, want, out)
			}
		}
	}
}

// With SVC the list holds what the tests of the program are built from, and go
// takes every name of it, also when the tests are in a package of their own.
func TestScopeWithExternalTests(t *testing.T) {
	script, err := filepath.Abs("../../tools/scope.sh")
	if err != nil {
		t.Fatal(err)
	}
	// Read here, so that go test does not keep an old result.
	if _, err := os.ReadFile(script); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, body := range map[string]string{
		"go.mod":                 "module dsp-lab\n\ngo 1.27\n",
		"services/a/a.go":        "package a\n",
		"services/a/a_test.go":   "package a_test\n\nimport (\n\t_ \"dsp-lab/platform/helper\"\n\t_ \"dsp-lab/services/a\"\n)\n",
		"platform/helper/h.go":   "package helper\n",
		"platform/unused/u.go":   "package unused\n",
		"services/other/main.go": "package main\n\nfunc main() {}\n",
	} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(name string, args ...string) string {
		cmd := exec.Command(name, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "SVC=a", "GOWORK=off", "GOFLAGS=-buildvcs=false")
		out, err := cmd.Output()
		if err != nil {
			var failed *exec.ExitError
			if errors.As(err, &failed) {
				out = failed.Stderr
			}
			t.Fatalf("%s %v: %v: %s", name, args, err, out)
		}
		return string(out)
	}
	pkgs := strings.Fields(run("sh", script))
	if want := []string{"dsp-lab/platform/helper", "dsp-lab/services/a"}; !slices.Equal(pkgs, want) {
		t.Errorf("packages %q, want %q", pkgs, want)
	}
	run("go", append([]string{"list"}, pkgs...)...)
}

// Without a list of storages the checks cover all three: a shorter default
// would leave make boundaries green on a part of them.
func TestStoragesCheckedByDefault(t *testing.T) {
	for _, script := range []string{"boundaries-db.sh", "check-storage.sh"} {
		t.Run(script, func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, "docker.log")
			// A docker that records its arguments and answers nothing, and a
			// flock that does not wait for a real check running elsewhere.
			for name, body := range map[string]string{
				"docker":  "#!/bin/sh\necho \"$*\" >>\"$DOCKER_LOG\"\n[ \"$1\" != info ] || echo 8\n",
				"flock":   "#!/bin/sh\n",
				"secrets": "",
			} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command("sh", script)
			cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
				"DOCKER_LOG="+log, "ENV_FILE="+filepath.Join(dir, "secrets"), "LIMITS=8gb", "IMAGE_VERSION=test",
				"DC_PROJECT=")
			// Every check fails against the empty answers: the names tell which ran.
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("passed without any answer:\n%s", out)
			}
			for _, want := range []string{"FAIL pg: ", "FAIL clickhouse: ", "FAIL redis: "} {
				if !strings.Contains(string(out), want) {
					t.Errorf("no %q in:\n%s", want, out)
				}
			}
			if script == "boundaries-db.sh" {
				calls, err := os.ReadFile(log)
				if err != nil || !strings.Contains(string(calls), " up -d --wait --wait-timeout 180 postgres clickhouse redis\n") {
					t.Errorf("%v: not all storages are started:\n%s", err, calls)
				}
			}
		})
	}
}
