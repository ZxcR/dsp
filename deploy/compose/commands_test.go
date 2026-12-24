package compose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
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
	script := "#!/bin/sh\n[ \"$1\" != info ] || { echo \"${FAKE_NCPU-20}\"; exit 0; }\necho \"args: $*\"\necho \"keys: ${DSP_TOKEN_KEYS-unset}\"\necho \"redis: ${REDIS_LAB_PASSWORD-unset}\"\necho \"cpuset: ${CPUSET_BIDDER-unset}\"\n"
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
// a large one keeps those of TZ 9.1, for both projects. The shell replaces
// neither.
func TestCoresByMachine(t *testing.T) {
	for _, project := range []string{"dsp-lab", "dsp-lab-check"} {
		for ncpu, file := range map[string]string{
			"2": "cpus-free.env", "4": "cpus-free.env", "7": "cpus-free.env",
			"8": "cpus-pinned.env", "20": "cpus-pinned.env",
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

// TZ 12: a target of a later stage says so and fails.
func TestTargetsOfLaterStages(t *testing.T) {
	for target, stage := range map[string]string{
		"bench": "1", "seed": "1", "run": "1", "ab": "1", "e2e": "1",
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
		"fmt":        {"sh tools/fmt.sh"},
		"vet":        {"go vet"},
		"lint-go":    {"sh tools/lint.sh\n"},
		"lint-own":   {"go -C tools/repocheck run . -root ../.."},
		"lint-ci":    {"sh tools/actionlint.sh\n"},
		"test-race":  {"go test -race"},
		"test-tools": {"go -C tools/repocheck test"},
		"fuzz": {"platform/token:FuzzOpenToken", "services/bidder/internal/openrtb:FuzzParseRequest",
			"sh tools/fuzz.sh $targets"},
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
