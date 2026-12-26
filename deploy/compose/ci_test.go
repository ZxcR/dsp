package compose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakes puts shell scripts named as the commands they replace first in PATH.
func fakes(t *testing.T, scripts map[string]string) (path string) {
	t.Helper()
	dir := t.TempDir()
	for name, body := range scripts {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return "PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH")
}

// The second "make migrate" must change nothing: migrate-check.sh reads what it
// prints.
func TestMigrateCheck(t *testing.T) {
	line := func(service, msg string) string {
		return `{"level":"INFO","msg":"` + msg + `","service":"` + service + `"}` + "\n"
	}
	const same = "no changes: all migrations of this program are applied"
	quiet := "all topics are as expected\n" + line("control", same) + line("billing", same) +
		line("analytics", same) + line("lab", same)
	for name, c := range map[string]struct {
		out  string
		exit string
		want string // empty: passes
	}{
		"nothing changed":  {quiet, "0", ""},
		"make failed":      {quiet, "2", "make migrate failed"},
		"silent":           {"", "0", "control does not report"},
		"one is missing":   {strings.Replace(quiet, line("lab", same), "", 1), "0", "lab does not report"},
		"applied":          {quiet + line("billing", "applied"), "0", "a migration was applied"},
		"finished":         {quiet + line("lab", "migrations finished"), "0", "a migration was applied"},
		"a new topic":      {quiet + "created topic bids\n", "0", "a topic was created"},
		"topics not asked": {strings.Replace(quiet, "all topics are as expected\n", "", 1), "0", "kafkactl does not report"},
	} {
		out := filepath.Join(t.TempDir(), "out")
		if err := os.WriteFile(out, []byte(c.out), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "migrate-check.sh")
		cmd.Env = append(os.Environ(), fakes(t, map[string]string{"make": "cat '" + out + "'\nexit " + c.exit + "\n"}))
		got, err := cmd.CombinedOutput()
		if (err == nil) != (c.want == "") || !strings.Contains(string(got), c.want) {
			t.Errorf("%s: want %q: %v\n%s", name, c.want, err, got)
		}
	}
}

// The journal of CI gets the logs of the containers and never a secret.
func TestDiagHidesSecrets(t *testing.T) {
	const (
		password = "0123456789abcdef0123456789abcdef0123456789abcdef"
		first    = "1111111111111111111111111111111111111111111111111111111111111111"
		second   = "2222222222222222222222222222222222222222222222222222222222222222"
		admin    = "333333333333333333333333333333333333333333333333"
	)
	file := filepath.Join(t.TempDir(), "secrets")
	secrets := "# comment\nPOSTGRES_LAB_PASSWORD=" + password + "\nDSP_TOKEN_KEYS=1:" + first + ",2:" + second + "\nCONTROL_ADMIN_KEY=" + admin + "\n"
	if err := os.WriteFile(file, []byte(secrets), 0o600); err != nil {
		t.Fatal(err)
	}
	// Every call of docker leaks everything, on both streams.
	path := fakes(t, map[string]string{"docker": "echo \"log of $*: " + password + " " + password + "\"\n" +
		"echo \"Authorization: Bearer " + admin + "\"\n" +
		"echo \"key " + second + " keys 1:" + first + ",2:" + second + "\" >&2\n"})
	run := func(file string) (string, error) {
		cmd := exec.Command("sh", "diag.sh")
		cmd.Env = append(os.Environ(), path, "ENV_FILE="+file)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	out, err := run(file)
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, secret := range []string{password, first, second, admin} {
		if strings.Contains(out, secret) {
			t.Errorf("a secret is printed:\n%s", out)
		}
	}
	for _, want := range []string{"compose -p dsp-lab ps -a", "compose -p dsp-lab logs", "[hidden]"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in:\n%s", want, out)
		}
	}
	// Without the file nothing can be hidden.
	out, err = run(file + ".missing")
	if err == nil || strings.Contains(out, password) || strings.Contains(out, "log of") {
		t.Errorf("printed without the file of secrets: %v\n%s", err, out)
	}
}

// The volumes hold the data of the stand: only VOLUMES=1 deletes them.
func TestDownKeepsVolumes(t *testing.T) {
	path := fakes(t, map[string]string{"docker": "echo \"args: $*\"\n"})
	for volumes, deleted := range map[string]bool{"": false, "0": false, "yes": false, "1": true} {
		cmd := exec.Command("make", "--no-print-directory", "-C", "../..", "down", "VOLUMES="+volumes)
		cmd.Env = append(os.Environ(), path, "MAKEFLAGS=", "MFLAGS=", "MAKELEVEL=")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "args: compose -p dsp-lab down --remove-orphans") ||
			strings.Contains(string(out), "--volumes") != deleted {
			t.Errorf("VOLUMES=%q: %v: %s", volumes, err, out)
		}
	}
}

// The builder is made once, and the cache is read only when the folder has one.
func TestBuildCache(t *testing.T) {
	log := filepath.Join(t.TempDir(), "docker.log")
	path := fakes(t, map[string]string{"docker": "echo \"$*\" >>'" + log + "'\n[ \"$2\" != inspect ] || exit \"$INSPECT\"\n"})
	dir := t.TempDir()
	run := func(inspect string, env ...string) (string, error) {
		if err := os.RemoveAll(log); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "build-cache.sh", dir)
		cmd.Env = append(append(os.Environ(), path, "INSPECT="+inspect, "BUILDX_BUILDER=b"), env...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return string(out), err
		}
		calls, err := os.ReadFile(log)
		return string(calls), err
	}
	calls, err := run("1")
	if err != nil || !strings.Contains(calls, "buildx create --name b --driver docker-container") ||
		strings.Contains(calls, "--cache-from") || !strings.Contains(calls, "--cache-to type=local,dest="+dir+",mode=max") {
		t.Errorf("an empty folder: %v: %s", err, calls)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	calls, err = run("0")
	if err != nil || strings.Contains(calls, "buildx create") || !strings.Contains(calls, "--cache-from type=local,src="+dir) {
		t.Errorf("a filled folder: %v: %s", err, calls)
	}
	if out, err := run("0", "BUILDX_BUILDER="); err == nil || !strings.Contains(out, "BUILDX_BUILDER") {
		t.Errorf("passed without a builder: %v: %s", err, out)
	}
}

// actionlint without a workflow would check nothing.
func TestLintCiWithoutWorkflows(t *testing.T) {
	script, err := filepath.Abs("../../tools/actionlint.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", script)
	cmd.Dir = t.TempDir()
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "no workflows") {
		t.Errorf("%v: %s", err, out)
	}
}
