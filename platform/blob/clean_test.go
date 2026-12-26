package blob

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestDelete(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	for _, key := range []string{"a/1", "a/2", "a/11", "b"} {
		put(t, d, key, key)
	}
	for range 2 { // the second time there is no object
		if err := d.Delete(ctx, "a/1"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Open(ctx, "a/1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("open after delete: %v", err)
	}
	// Absent in other ways: no folder, under an object, a folder.
	for _, key := range []string{"no/such/key", "b/under", "a"} {
		if err := d.Delete(ctx, key); err != nil {
			t.Errorf("Delete(%q): %v", key, err)
		}
	}
	if got := list(t, d, ""); !slices.Equal(got, []string{"a/11", "a/2", "b"}) {
		t.Errorf("left %v", got)
	}
	// An empty folder is not an object either.
	for _, key := range []string{"a/2", "a/11", "a"} {
		if err := d.Delete(ctx, key); err != nil {
			t.Errorf("Delete(%q): %v", key, err)
		}
	}
	if info, err := os.Stat(filepath.Join(dir, "a")); err != nil || !info.IsDir() {
		t.Errorf("the folder is gone: %v", err)
	}
	put(t, d, "a/3", "again")
}

func TestDeleteRefuses(t *testing.T) {
	outer := t.TempDir()
	dir := filepath.Join(outer, "root")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(outer, "victim")
	if err := os.WriteFile(outside, []byte("v"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outer, filepath.Join(dir, "out")); err != nil {
		t.Fatal(err)
	}
	d := open(t, dir)
	put(t, d, "a/k", "x")
	for _, key := range []string{"", ".", "..", "../victim", "a/../../victim", "/a/k", "a/.tmp-x", `a\k`} {
		if err := d.Delete(ctx, key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Delete(%q): %v", key, err)
		}
	}
	if err := d.Delete(ctx, "out/victim"); err == nil {
		t.Error("deleted through a link that leaves the root")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := d.Delete(canceled, "a/k"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: %v", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Error(err)
	}
	if got := read(t, d, "a/k"); got != "x" {
		t.Errorf("got %q", got)
	}
}

// age makes a file look as if it was last written that long ago.
func age(t *testing.T, name string, by time.Duration) {
	t.Helper()
	at := time.Now().Add(-by)
	if err := os.Chtimes(name, at, at); err != nil {
		t.Fatal(err)
	}
}

func write(t *testing.T, name string, by time.Duration) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	age(t, name, by)
}

func TestRemoveTemp(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	put(t, d, "a/b/object", "x")
	age(t, filepath.Join(dir, "a/b/object"), 48*time.Hour)
	old := []string{".tmp-root", "a/.tmp-one", "a/b/.tmp-two"}
	for _, name := range old {
		write(t, filepath.Join(dir, name), 2*time.Hour)
	}
	write(t, filepath.Join(dir, "a/.tmp-fresh"), time.Minute)
	write(t, filepath.Join(dir, "a/.hidden"), 2*time.Hour) // not ours
	outside := filepath.Join(t.TempDir(), ".tmp-outside")
	write(t, outside, 2*time.Hour)
	if err := os.Symlink(filepath.Dir(outside), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}

	for _, want := range []int{len(old), 0} {
		n, err := d.RemoveTemp(ctx, time.Hour)
		if err != nil || n != want {
			t.Fatalf("removed %d, %v; want %d", n, err, want)
		}
	}
	got := files(t, dir)
	want := []string{"a/.hidden", "a/.tmp-fresh", "a/b/object", "link"}
	if !slices.Equal(got, want) {
		t.Errorf("left %v, want %v", got, want)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Error(err)
	}
}

func TestRemoveTempRefuses(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	write(t, filepath.Join(dir, ".tmp-x"), time.Hour)
	for _, olderThan := range []time.Duration{0, -time.Hour} {
		if n, err := d.RemoveTemp(ctx, olderThan); err == nil || n != 0 {
			t.Errorf("age %v: removed %d, %v", olderThan, n, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if n, err := d.RemoveTemp(canceled, time.Minute); !errors.Is(err, context.Canceled) || n != 0 {
		t.Errorf("canceled: removed %d, %v", n, err)
	}
	if got := files(t, dir); !slices.Equal(got, []string{".tmp-x"}) {
		t.Errorf("left %v", got)
	}
}

// A Put that waits for its source for longer than the age is not abandoned.
func TestRemoveTempKeepsARunningPut(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	sent := false
	err := d.Put(ctx, "a/k", readerFunc(func(p []byte) (int, error) {
		if !sent {
			sent = true
			return copy(p, "whole"), nil
		}
		names := files(t, dir)
		if len(names) != 1 || !strings.HasPrefix(names[0], "a/.tmp-") {
			t.Fatalf("files %v", names)
		}
		age(t, filepath.Join(dir, names[0]), 2*time.Hour)
		if n, err := d.RemoveTemp(ctx, time.Hour); err != nil || n != 0 {
			t.Errorf("removed %d, %v", n, err)
		}
		return 0, io.EOF
	}))
	if err != nil || read(t, d, "a/k") != "whole" {
		t.Fatalf("Put: %v", err)
	}
}

// The lock is held until the file has its final name: a cleanup that comes just
// before the rename finds it locked.
func TestPutHoldsTheLockUntilTheRename(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	rename := d.rename
	d.rename = func(oldname, newname string) error {
		age(t, filepath.Join(dir, oldname), 2*time.Hour)
		if n, err := open(t, dir).RemoveTemp(ctx, time.Hour); err != nil || n != 0 {
			t.Errorf("removed %d, %v", n, err)
		}
		return rename(oldname, newname)
	}
	put(t, d, "a/k", "whole")
	if got := read(t, d, "a/k"); got != "whole" {
		t.Errorf("got %q", got)
	}
}

// The same from another process, and after it was killed its file goes away.
func TestRemoveTempAfterAKilledWriter(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir)
	cmd := exec.Command(os.Args[0], "-test.run=^TestKilledWriter$")
	cmd.Env = append(os.Environ(), killEnv+"="+dir, killEnv+"_KEY=a/new")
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
	defer func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("child said %q, %v", line, err)
	}
	names := files(t, dir)
	if len(names) != 1 {
		t.Fatalf("files %v", names)
	}
	age(t, filepath.Join(dir, names[0]), 2*time.Hour)
	if n, err := d.RemoveTemp(ctx, time.Hour); err != nil || n != 0 {
		t.Fatalf("while the writer lives: removed %d, %v", n, err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if n, err := d.RemoveTemp(ctx, time.Hour); err != nil || n != 1 {
		t.Fatalf("after the kill: removed %d, %v", n, err)
	}
	if got := files(t, dir); len(got) != 0 {
		t.Errorf("left %v", got)
	}
}
