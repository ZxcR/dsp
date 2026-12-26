package compose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The lines of a file of secrets and the value Compose 2.19 takes from each,
// seen with "docker compose config". All values are made up.
var composeValues = []struct{ line, want string }{
	{"A=made-up-value", "made-up-value"},
	{"A=made-up-value  ", "made-up-value"},
	{"A=made-up-value # a comment", "made-up-value"},
	{"A=made-up-value #", "made-up-value"},
	{"A=made-up#value", "made-up#value"},
	{"A=made-up-value\t# after a tab", "made-up-value\t# after a tab"},
	{"A=\"made-up-value\" # a comment", "made-up-value"},
	{"A=\"made-up-value\"#close", "made-up-value"},
	{"A=\"made-up # value\"", "made-up # value"},
	{"A='made-up-value' # a comment", "made-up-value"},
	{"A='made-up #value' #c", "made-up #value"},
	{"A=made\"up\"value # c", "made\"up\"value"},
	{"  export A = made-up-value  # c", "made-up-value"},
	{"A: made-up-value # c", "made-up-value"},
	{"A=made-up-value\r", "made-up-value"},
	{"A= # c", "# c"},
	{"A=", ""},
	{"A=\"\" # c", ""},
	{"A=''", ""},
}

func TestEnvValue(t *testing.T) {
	file := filepath.Join(t.TempDir(), "secrets")
	value := func(text string) string {
		if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("sh", "env-value.sh", file, "A").CombinedOutput()
		if err != nil {
			t.Fatalf("%q: %v: %s", text, err, out)
		}
		return strings.TrimSuffix(string(out), "\n")
	}
	for _, c := range composeValues {
		if got := value(c.line + "\n"); got != c.want {
			t.Errorf("%q: got %q, want %q", c.line, got, c.want)
		}
	}
	// The last line of the name wins; other names and comments are not it.
	if got := value("A=old\n# A=commented\nAB=other\nBA=other\nA=new"); got != "new" {
		t.Errorf("the last line: %q", got)
	}
	if got := value("AB=other\n"); got != "" {
		t.Errorf("no such name: %q", got)
	}
}

// The journal of CI has no value of the file, however its line is written.
func TestDiagHidesEveryForm(t *testing.T) {
	const secret = "made-up-secret-0123456789"
	for _, line := range []string{
		"A=" + secret + " # a comment", "A=\"" + secret + "\" # c", "A='" + secret + "' # c",
		"A=\"" + secret + "\"#c", "  export A = " + secret + "  # c", "A: " + secret + " # c",
		"A=1:" + secret + ",2:other # c",
	} {
		file := filepath.Join(t.TempDir(), "secrets")
		if err := os.WriteFile(file, []byte(line+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "diag.sh")
		// Only the clean value, as a program would log it.
		cmd.Env = append(os.Environ(), "ENV_FILE="+file,
			fakes(t, map[string]string{"docker": "echo 'log: " + secret + " end'\n"}))
		out, err := cmd.CombinedOutput()
		if err != nil || strings.Contains(string(out), secret) || !strings.Contains(string(out), "log: [hidden] end") {
			t.Errorf("%q: %v:\n%s", line, err, out)
		}
	}
}

// A file open to others is narrowed to 0600 when a name is added to it, and an
// empty key is told with what to do about it; no value is printed.
func TestEnvFileModeAndEmptyKey(t *testing.T) {
	const old = "made-up-old-password-0123456789"
	run := func(text string, mode os.FileMode) (out, after string, got os.FileMode) {
		t.Helper()
		file := filepath.Join(t.TempDir(), "secrets")
		if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(file, mode); err != nil {
			t.Fatal(err)
		}
		output, err := exec.Command("sh", "env.sh", file).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, output)
		}
		info, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(output), old) {
			t.Errorf("a value is printed: %s", output)
		}
		return string(output), string(data), info.Mode().Perm()
	}
	const before = "POSTGRES_ADMIN_PASSWORD=" + old + "\n"
	for _, mode := range []os.FileMode{0o644, 0o660, 0o604, 0o700} {
		out, _, got := run(before, mode)
		if got != 0o600 || !strings.Contains(out, "mode narrowed to 0600") {
			t.Errorf("%o: mode %o: %s", mode, got, out)
		}
	}
	for _, mode := range []os.FileMode{0o600} {
		if out, _, got := run(before, mode); got != mode || strings.Contains(out, "narrowed") {
			t.Errorf("%o: mode %o: %s", mode, got, out)
		}
	}
	// Nothing to add: the file is the owner's business.
	_, full, _ := run(before, 0o600)
	if out, _, got := run(full, 0o644); got != 0o644 || strings.Contains(out, "narrowed") {
		t.Errorf("a full file: mode %o: %s", got, out)
	}

	const told = "CONTROL_ADMIN_KEY is there but its value is empty: delete that line and run make env again"
	for _, line := range []string{"CONTROL_ADMIN_KEY=", "CONTROL_ADMIN_KEY=\"\" # c", "export CONTROL_ADMIN_KEY = "} {
		out, after, _ := run(before+line+"\n", 0o600)
		if !strings.Contains(out, told) || !strings.HasPrefix(after, before+line+"\n") ||
			strings.Count(after, "CONTROL_ADMIN_KEY") != 1 {
			t.Errorf("%q: %s", line, out)
		}
		// Also when there is nothing else to add.
		if again, same, _ := run(after, 0o600); !strings.Contains(again, told) || same != after {
			t.Errorf("%q, again: %s", line, again)
		}
	}
	// A later line with a value is what Compose takes.
	if out, _, _ := run("CONTROL_ADMIN_KEY=\nCONTROL_ADMIN_KEY="+old+"\n", 0o600); strings.Contains(out, "empty") {
		t.Errorf("a later value: %s", out)
	}
	// The form with a colon is that name too: a new line would replace its value.
	if _, after, _ := run("CONTROL_ADMIN_KEY: "+old+"\n", 0o600); strings.Count(after, "CONTROL_ADMIN_KEY") != 1 {
		t.Error("a name with a colon is added again")
	}
}

// The command of the instruction for the kill switch: it takes the key from the
// file of secrets and gives it to curl by its input, not as an argument.
func TestKillSwitchCommand(t *testing.T) {
	const key = "made-up-key-of-the-administrator-0123456789"
	text, err := os.ReadFile("../../docs/runbooks/bidder-updates-unknown.md")
	if err != nil {
		t.Fatal(err)
	}
	_, block, ok := strings.Cut(string(text), "```sh\n")
	block, _, ok2 := strings.Cut(block, "```")
	if !ok || !ok2 {
		t.Fatal("no command")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secrets"), []byte("CONTROL_ADMIN_KEY=\""+key+"\" # c\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	repository, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(repository, "deploy"), filepath.Join(dir, "deploy")); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-eu", "-c", block)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "ENV_FILE=secrets", fakes(t, map[string]string{"curl": "echo \"$*\" >args\ncat >input\n"}))
	out, err := cmd.CombinedOutput()
	if err != nil || strings.Contains(string(out), key) {
		t.Fatalf("%v: %s", err, out)
	}
	args, err1 := os.ReadFile(filepath.Join(dir, "args"))
	input, err2 := os.ReadFile(filepath.Join(dir, "input"))
	if err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}
	if strings.Contains(string(args), key) || string(input) != "Authorization: Bearer "+key+"\n" {
		t.Errorf("arguments %q, input of %d bytes", args, len(input))
	}
	for _, want := range []string{"-H @-", `{"on":true}`, "http://127.0.0.1:18080/v1/system/kill-switch"} {
		if !strings.Contains(string(args), want) {
			t.Errorf("no %q in %q", want, args)
		}
	}
}
