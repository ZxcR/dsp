package blob

import (
	"bufio"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
)

var ctx = context.Background()

func open(t *testing.T, dir string) *Dir {
	t.Helper()
	d, err := NewDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func put(t *testing.T, d *Dir, key, body string) {
	t.Helper()
	if err := d.Put(ctx, key, strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, d *Dir, key string) string {
	t.Helper()
	r, err := d.Open(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func list(t *testing.T, d *Dir, prefix string) []string {
	t.Helper()
	keys, err := d.List(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// files returns everything in the directory, hidden files included.
func files(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := fs.WalkDir(os.DirFS(dir), ".", func(name string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() {
			out = append(out, name)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestPutOpenList(t *testing.T) {
	d := open(t, t.TempDir())
	if keys := list(t, d, ""); len(keys) != 0 {
		t.Fatalf("empty store lists %v", keys)
	}
	put(t, d, "snapshots/full-1", "one")
	put(t, d, "snapshots/full-2", "two")
	put(t, d, "snapshots/delta/3", "three")
	put(t, d, "snapshots-old", "four")
	put(t, d, "top", "")

	if got := read(t, d, "snapshots/full-1"); got != "one" {
		t.Errorf("got %q", got)
	}
	old, err := d.Open(ctx, "snapshots/full-1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = old.Close() }()
	put(t, d, "snapshots/full-1", "replaced")
	if got := read(t, d, "snapshots/full-1"); got != "replaced" {
		t.Errorf("after replace: %q", got)
	}
	if b, err := io.ReadAll(old); err != nil || string(b) != "one" {
		t.Errorf("an open reader sees %q, %v", b, err)
	}

	for prefix, want := range map[string][]string{
		"":                 {"snapshots-old", "snapshots/delta/3", "snapshots/full-1", "snapshots/full-2", "top"},
		"snapshots":        {"snapshots-old", "snapshots/delta/3", "snapshots/full-1", "snapshots/full-2"},
		"snapshots/":       {"snapshots/delta/3", "snapshots/full-1", "snapshots/full-2"},
		"snapshots/full-":  {"snapshots/full-1", "snapshots/full-2"},
		"snapshots/full-2": {"snapshots/full-2"},
		"nothing/":         nil,
		"top/":             nil,
		"top/x/y":          nil,
	} {
		if got := list(t, d, prefix); !slices.Equal(got, want) {
			t.Errorf("List(%q) = %v, want %v", prefix, got, want)
		}
	}
}

func TestNotFound(t *testing.T) {
	d := open(t, t.TempDir())
	put(t, d, "a/b", "x")
	for _, key := range []string{"missing", "a/missing", "no/such/key", "a", "a/b/c"} {
		if _, err := d.Open(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Errorf("Open(%q): %v", key, err)
		}
	}
	if _, err := NewDir(filepath.Join(t.TempDir(), "absent")); !errors.Is(err, ErrNotFound) {
		t.Errorf("NewDir of a missing folder: %v", err)
	}
}

func TestInvalidKeys(t *testing.T) {
	outer := t.TempDir()
	root := filepath.Join(outer, "root")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	d := open(t, root)
	for _, key := range []string{
		"", ".", "..", "../x", "a/../../x", "/etc/passwd", "a//b", "a/", "./a",
		`a\b`, `..\x`, "a\x00b", ".hidden", "a/.tmp-1", ".dir/a",
	} {
		if err := d.Put(ctx, key, strings.NewReader("x")); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Put(%q): %v", key, err)
		}
		if _, err := d.Open(ctx, key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Open(%q): %v", key, err)
		}
	}
	for _, prefix := range []string{"..", "../", "/", "a/../", `a\`, "a//", ".tmp"} {
		if _, err := d.List(ctx, prefix); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("List(%q): %v", prefix, err)
		}
	}
	if got := files(t, outer); len(got) != 0 {
		t.Errorf("files appeared: %v", got)
	}
}

func TestSymlinksDoNotLeaveTheRoot(t *testing.T) {
	outside, root := t.TempDir(), t.TempDir()
	secret := filepath.Join(outside, "secret")
	if err := os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"dir": outside, "file": secret, "rel": "../" + filepath.Base(outside)} {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	d := open(t, root)
	for _, key := range []string{"dir/secret", "file", "rel/secret"} {
		if r, err := d.Open(ctx, key); err == nil {
			_ = r.Close()
			t.Errorf("Open(%q) read outside the root", key)
		}
	}
	for _, key := range []string{"dir/new", "rel/new", "dir/sub/new"} {
		if err := d.Put(ctx, key, strings.NewReader("x")); err == nil {
			t.Errorf("Put(%q) wrote outside the root", key)
		}
	}
	for _, prefix := range []string{"dir/", "rel/"} {
		if keys, err := d.List(ctx, prefix); err == nil && len(keys) != 0 {
			t.Errorf("List(%q) = %v", prefix, keys)
		}
	}
	if keys := list(t, d, ""); len(keys) != 0 {
		t.Errorf("links are listed: %v", keys)
	}
	// Writing over a link replaces the link, not what it points to.
	put(t, d, "file", "mine")
	if b, err := os.ReadFile(secret); err != nil || string(b) != "secret" {
		t.Errorf("outside file is %q, %v", b, err)
	}
	if got := files(t, outside); !slices.Equal(got, []string{"secret"}) {
		t.Errorf("outside: %v", got)
	}
}

func TestNamedPipeDoesNotHang(t *testing.T) {
	root := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(root, "pipe"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := open(t, root).Open(ctx, "pipe"); !errors.Is(err, ErrNotFound) {
		t.Errorf("got %v", err)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestInterruptedPutLeavesNothing(t *testing.T) {
	broken := errors.New("source broke")
	cancelCtx, cancel := context.WithCancel(ctx)
	lastCtx, stopLast := context.WithCancel(ctx)
	t.Cleanup(stopLast)
	cancelLast := stopLast
	calls := 0
	tests := map[string]struct {
		ctx  context.Context
		r    io.Reader
		want error
	}{
		"source error": {ctx, io.MultiReader(strings.NewReader("half"), iotest.ErrReader(broken)), broken},
		"canceled while reading": {cancelCtx, readerFunc(func(p []byte) (int, error) {
			if calls++; calls > 1 {
				return 0, io.EOF
			}
			cancel()
			return copy(p, "half"), nil
		}), context.Canceled},
		"canceled at the end": {cancelCtx, strings.NewReader(""), context.Canceled},
		// Canceled by the last read itself: only the check before the rename
		// can see it.
		"canceled after the last read": {lastCtx, readerFunc(func([]byte) (int, error) {
			cancelLast()
			return 0, io.EOF
		}), context.Canceled},
	}
	for _, name := range []string{"source error", "canceled while reading", "canceled at the end", "canceled after the last read"} {
		tt := tests[name]
		dir := t.TempDir()
		d := open(t, dir)
		put(t, d, "a/old", "previous")
		for _, key := range []string{"a/old", "a/new"} {
			if name == "canceled after the last read" {
				last, stop := context.WithCancel(ctx)
				t.Cleanup(stop)
				tt.ctx, cancelLast = last, stop
			}
			calls = 0
			if err := d.Put(tt.ctx, key, tt.r); !errors.Is(err, tt.want) {
				t.Errorf("%s: Put(%q): %v", name, key, err)
			}
		}
		if got := read(t, d, "a/old"); got != "previous" {
			t.Errorf("%s: the old object is %q", name, got)
		}
		if got := files(t, dir); !slices.Equal(got, []string{"a/old"}) {
			t.Errorf("%s: files %v", name, got)
		}
	}
}

func TestObjectIsInvisibleUntilComplete(t *testing.T) {
	d := open(t, t.TempDir())
	put(t, d, "k", "previous")
	step := 0
	err := d.Put(ctx, "k", readerFunc(func(p []byte) (int, error) {
		step++
		if step == 1 {
			return copy(p, "new"), nil
		}
		if got := read(t, d, "k"); got != "previous" {
			t.Errorf("during the write the object is %q", got)
		}
		if got := list(t, d, ""); !slices.Equal(got, []string{"k"}) {
			t.Errorf("during the write List = %v", got)
		}
		return 0, io.EOF
	}))
	if err != nil || read(t, d, "k") != "new" {
		t.Fatalf("%v", err)
	}
}

const killEnv = "BLOB_TEST_KILL_DIR"

// TestKilledWriter is the child of TestPutSurvivesKill: it writes half of two
// objects' content and waits to be killed.
func TestKilledWriter(t *testing.T) {
	dir := os.Getenv(killEnv)
	if dir == "" {
		t.Skip("runs only as a child process")
	}
	d := open(t, dir)
	sent := false
	err := d.Put(ctx, os.Getenv(killEnv+"_KEY"), readerFunc(func(p []byte) (int, error) {
		if !sent {
			sent = true
			return copy(p, "half of the new content"), nil
		}
		// The first piece is in the file by now.
		_, _ = io.WriteString(os.Stdout, "ready\n")
		_, _ = io.ReadAll(os.Stdin) // blocks until the parent kills us
		return 0, errors.New("parent is gone")
	}))
	t.Fatal(err)
}

func TestPutSurvivesKill(t *testing.T) {
	for _, key := range []string{"a/old", "a/new"} {
		dir := t.TempDir()
		d := open(t, dir)
		put(t, d, "a/old", "previous")

		cmd := exec.Command(os.Args[0], "-test.run=^TestKilledWriter$")
		cmd.Env = append(os.Environ(), killEnv+"="+dir, killEnv+"_KEY="+key)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil || line != "ready\n" {
			t.Fatalf("child said %q, %v", line, err)
		}
		if err := cmd.Process.Kill(); err != nil { // SIGKILL
			t.Fatal(err)
		}
		_ = cmd.Wait()
		_ = stdin.Close()

		if got := list(t, d, ""); !slices.Equal(got, []string{"a/old"}) {
			t.Errorf("%s: List = %v", key, got)
		}
		if got := read(t, d, "a/old"); got != "previous" {
			t.Errorf("%s: the old object is %q", key, got)
		}
		if n := len(files(t, dir)); n != 2 {
			t.Errorf("%s: %d files, want the object and one hidden leftover", key, n)
		}
	}
}
