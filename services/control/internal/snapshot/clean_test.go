package snapshot

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"dsp-lab/platform/blob"
)

// Ten files stay, and the one of the pointer besides them when it is older.
func TestCleanKeepsTheFileOfThePointer(t *testing.T) {
	dir, err := blob.NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dir.Close() }()
	put := func(key, content string) {
		t.Helper()
		if err := dir.Put(t.Context(), key, strings.NewReader(content)); err != nil {
			t.Fatal(err)
		}
	}
	for v := range uint64(13) {
		put(path(v+1), "x")
	}
	put(pointerKey, `{"version":2}`)
	w := &Writer{Options: Options{Files: dir}}
	if err := w.clean(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	got, err := dir.List(t.Context(), prefix)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{pointerKey, path(2)}
	for v := 4; v <= 13; v++ {
		want = append(want, fmt.Sprintf("snapshots/%d.pb.zst", v))
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("files %v, want %v", got, want)
	}
}
