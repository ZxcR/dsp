package snapshot

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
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

// Written campaign by campaign, the file is still one message in one frame.
func TestFileByParts(t *testing.T) {
	f, err := newFile()
	if err != nil {
		t.Fatal(err)
	}
	want := &dspv1.Snapshot{
		Version: 9, CreatedMs: 8, Offsets: []*dspv1.PartitionOffset{{Partition: 1, NextOffset: 2}},
		KillSwitch: &dspv1.KillSwitch{On: true, Version: 3},
	}
	for i := range 3000 {
		c := &dspv1.Campaign{Id: uint32(i), Timezone: strings.Repeat("z", i%200)}
		want.Campaigns = append(want.Campaigns, c)
		if err := f.add(c); err != nil {
			t.Fatal(err)
		}
	}
	data, err := f.finish(&dspv1.Snapshot{
		Version: want.Version, CreatedMs: want.CreatedMs, Offsets: want.Offsets, KillSwitch: want.KillSwitch,
	})
	if err != nil {
		t.Fatal(err)
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	raw, err := decoder.DecodeAll(data, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := &dspv1.Snapshot{}
	if err := proto.Unmarshal(raw, got); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, want) || f.campaigns != 3000 {
		t.Errorf("%d campaigns, read %d", f.campaigns, len(got.Campaigns))
	}
}
