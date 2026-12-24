package violations

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The tests of tools/buf-breaking.sh run it, with the real buf, on small
// repositories of their own: the states of main cannot be made in a copy of this
// one.

const (
	contract = "api/proto/dsp/v1/a.proto"
	twoField = "syntax = \"proto3\";\n\npackage dsp.v1;\n\nmessage A {\n  int64 one = 1;\n  int64 two = 2;\n}\n"
	oneField = "syntax = \"proto3\";\n\npackage dsp.v1;\n\nmessage A {\n  int64 one = 1;\n}\n"
	gone     = `Previously present field "2"`
	zeros    = "0000000000000000000000000000000000000000"
)

type history struct {
	t      *testing.T
	dir    string
	script string
	path   string // PATH with a "go" that runs the built buf
}

// newHistory is a repository on main whose only commit has no contracts.
func newHistory(t *testing.T, buf string) history {
	t.Helper()
	script, err := filepath.Abs(source + "/tools/buf-breaking.sh")
	if err != nil {
		t.Fatal(err)
	}
	// "go tool -modfile=tools/go.mod buf ..." of the script.
	bin := t.TempDir()
	shim := "#!/bin/sh\n[ \"$1 $2 $3\" = 'tool -modfile=tools/go.mod buf' ] || exit 9\nshift 3\nexec '" + buf + "' \"$@\"\n"
	write(t, filepath.Join(bin, "go"), []byte(shim), 0o755)
	h := history{t: t, dir: t.TempDir(), script: script, path: bin + string(os.PathListSeparator) + os.Getenv("PATH")}
	h.git("init", "--quiet", "--initial-branch=main")
	h.commit(map[string]string{"buf.yaml": "version: v2\nmodules:\n  - path: api/proto\nbreaking:\n  use:\n    - FILE\n"})
	return h
}

// environment leaves out what the machine and CI would add.
func environment(extra ...string) []string {
	var env []string
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if !strings.HasPrefix(name, "GIT_") && !strings.HasPrefix(name, "BUF_") {
			env = append(env, entry)
		}
	}
	return append(append(env, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid"), extra...)
}

func (h history) git(args ...string) string {
	h.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir, cmd.Env = h.dir, environment()
	out, err := cmd.CombinedOutput()
	if err != nil {
		h.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// commit writes the files and returns the new commit.
func (h history) commit(files map[string]string) string {
	h.t.Helper()
	for name, body := range files {
		write(h.t, filepath.Join(h.dir, name), []byte(body), 0o644)
	}
	h.git("add", "--all")
	h.git("commit", "--quiet", "--allow-empty", "--message=c")
	return h.git("rev-parse", "HEAD")
}

func (h history) run(env ...string) (string, error) {
	cmd := exec.Command("sh", h.script)
	cmd.Dir = h.dir
	// GITHUB_REF of CI must not turn a test branch into main.
	cmd.Env = environment(append([]string{"PATH=" + h.path, "GITHUB_REF="}, env...)...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (h history) passes(env ...string) string {
	h.t.Helper()
	out, err := h.run(env...)
	if err != nil {
		h.t.Errorf("%v: %v\n%s", env, err, out)
	}
	return out
}

func (h history) fails(reason string, env ...string) {
	h.t.Helper()
	out, err := h.run(env...)
	if err == nil || !strings.Contains(out, reason) {
		h.t.Errorf("%v: want a failure with %q: %v\n%s", env, reason, err, out)
	}
}

func before(commit string) string { return "BUF_BREAKING_BEFORE=" + commit }

func TestBufBreaking(t *testing.T) {
	root, err := filepath.Abs(source)
	if err != nil {
		t.Fatal(err)
	}
	buf := strings.TrimSpace(command(t, root, "go", "tool", "-modfile=tools/go.mod", "-n", "buf"))

	// main with contracts, then a commit on main that deletes a field.
	deleted := func(t *testing.T) (h history, full string) {
		h = newHistory(t, buf)
		full = h.commit(map[string]string{contract: twoField})
		h.commit(map[string]string{contract: oneField})
		return h, full
	}

	t.Run("deleted on main", func(t *testing.T) {
		h, full := deleted(t)
		h.fails(gone)               // the parent
		h.fails(gone, before(full)) // CI
		h.fails(gone, before(full), "GITHUB_REF=refs/heads/main")
		// After the push origin/main is the new state too.
		h.git("update-ref", "refs/remotes/origin/main", "HEAD")
		h.fails(gone, before(full))
		h.fails(gone)
		// A detached HEAD that CI names main.
		h.git("checkout", "--quiet", "--detach")
		h.git("update-ref", "refs/heads/main", "HEAD")
		h.fails(gone, before(full), "GITHUB_REF=refs/heads/main")
	})

	t.Run("fields only added on main", func(t *testing.T) {
		h := newHistory(t, buf)
		one := h.commit(map[string]string{contract: oneField})
		h.commit(map[string]string{contract: twoField})
		h.passes()
		h.passes(before(one))
	})

	// The parent of HEAD no longer has the field: only the state before the
	// push shows the deletion.
	t.Run("push of several commits", func(t *testing.T) {
		h, full := deleted(t)
		h.commit(map[string]string{"other": "x"})
		h.passes()
		h.fails(gone, before(full))
	})

	t.Run("merge commit", func(t *testing.T) {
		h := newHistory(t, buf)
		one := h.commit(map[string]string{contract: oneField})
		h.git("checkout", "--quiet", "-b", "side")
		h.commit(map[string]string{"side": "x"})
		h.git("checkout", "--quiet", "main")
		full := h.commit(map[string]string{contract: twoField})
		h.git("merge", "--quiet", "--no-ff", "--no-commit", "side")
		h.commit(map[string]string{contract: oneField}) // the merge drops the field
		h.fails(gone)                                   // the first parent
		h.fails(gone, before(full))
		// The other way round: main was merged into side, and main moved to the
		// merge. Its second parent is the previous main.
		h.git("reset", "--quiet", "--hard", one)
		h.git("checkout", "--quiet", "side")
		h.git("checkout", "--quiet", "main")
		h.git("merge", "--quiet", "--ff-only", "side")
		full = h.commit(map[string]string{contract: twoField})
		h.git("checkout", "--quiet", "-b", "feature", one)
		h.commit(map[string]string{"feature": "x"})
		h.git("merge", "--quiet", "--no-ff", "--no-commit", "main")
		h.commit(map[string]string{contract: oneField})
		h.git("branch", "--force", "main", "feature")
		h.git("checkout", "--quiet", "main")
		h.fails(gone)
		h.fails(gone, before(full))
	})

	// A new branch main has no previous state: the contracts are compared with
	// the first ones there were.
	t.Run("new branch", func(t *testing.T) {
		h, _ := deleted(t)
		h.commit(map[string]string{"other": "x"})
		h.fails(gone, before(zeros))
	})

	t.Run("previous state without contracts", func(t *testing.T) {
		h := newHistory(t, buf)
		empty := h.git("rev-parse", "HEAD")
		h.commit(map[string]string{contract: twoField})
		h.commit(map[string]string{contract: oneField})
		h.fails(gone, before(empty))
	})

	t.Run("force push", func(t *testing.T) {
		h, _ := deleted(t)
		// The old commit is not in the clone.
		h.fails("is not in the clone", before(strings.Repeat("1", 40)))
		// It is, for example another branch has it: compared like any other.
		h.git("checkout", "--quiet", "-b", "old", "HEAD~1")
		old := h.commit(map[string]string{contract: strings.Replace(twoField, "two = 2;", "two = 2;\n  int64 three = 3;", 1)})
		h.git("checkout", "--quiet", "main")
		h.fails(`Previously present field "3"`, before(old))
	})

	t.Run("what is not a commit", func(t *testing.T) {
		h, _ := deleted(t)
		h.fails("is not a commit hash", before("HEAD"))
	})

	t.Run("main without a previous commit", func(t *testing.T) {
		h := newHistory(t, buf)
		h.git("checkout", "--quiet", "--orphan", "root")
		h.commit(map[string]string{contract: twoField})
		h.git("branch", "--quiet", "--force", "main", "root")
		h.git("checkout", "--quiet", "main")
		h.fails("there is no previous state")
	})

	t.Run("shallow clone of main", func(t *testing.T) {
		h, full := deleted(t)
		clone := h
		clone.dir = filepath.Join(t.TempDir(), "clone")
		h.git("clone", "--quiet", "--depth=1", "file://"+h.dir, clone.dir)
		clone.fails("the clone is shallow")
		clone.fails("is not in the clone", before(full))
	})

	// Other branches are compared with main, whatever CI says about the branch.
	t.Run("another branch", func(t *testing.T) {
		h := newHistory(t, buf)
		full := h.commit(map[string]string{contract: twoField})
		h.git("checkout", "--quiet", "-b", "side")
		h.commit(map[string]string{contract: oneField})
		h.commit(map[string]string{"other": "x"})
		for _, env := range []string{before(zeros), before(full), before(strings.Repeat("1", 40))} {
			h.fails(gone, env, "GITHUB_REF=refs/heads/side")
		}
		h.fails(gone)
		h.git("revert", "--no-edit", "HEAD~1")
		if out := h.passes(); strings.Count(out, "against ") != 1 {
			t.Errorf("want only main:\n%s", out)
		}
	})
}
