package seed

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/lab/internal/snapfile"
)

func options(dir string, now int64, environ ...string) Options {
	return Options{
		ConfigDir: "../../../configs", Profile: "laptop", Environ: environ,
		FilesDir: dir, Campaigns: 2000, Profiles: -1, NowMs: now,
	}
}

func seeded(t *testing.T, o Options) *dspv1.Snapshot {
	t.Helper()
	if err := Run(o, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	_, snap, err := snapfile.Read(o.FilesDir)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

// without returns the bytes of the snapshot without its version and time.
func without(t *testing.T, s *dspv1.Snapshot) []byte {
	t.Helper()
	s.Version, s.CreatedMs = 0, 0
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestOneSeedOneSnapshot(t *testing.T) {
	first := seeded(t, options(t.TempDir(), 1000))
	second := seeded(t, options(t.TempDir(), 2000))
	if first.Version != 1000 || second.Version != 2000 || len(first.Campaigns) != 2000 {
		t.Fatal(first.Version, second.Version, len(first.Campaigns))
	}
	if !bytes.Equal(without(t, first), without(t, second)) {
		t.Error("one seed gave two snapshots")
	}
	other := options(t.TempDir(), 1000)
	other.ConfigDir = seedTwo(t)
	if bytes.Equal(without(t, first), without(t, seeded(t, other))) {
		t.Error("two seeds gave one snapshot")
	}
}

func TestProfilesAreNotCreated(t *testing.T) {
	var logs strings.Builder
	o := options(t.TempDir(), 1000)
	o.Profiles = 77
	if err := Run(o, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "profiles are not created at stage 1") || !strings.Contains(logs.String(), "profiles_skipped=77") {
		t.Error(logs.String())
	}
}

func TestMissing(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	o := options("", 1)
	if err := Run(o, log); err == nil || !strings.Contains(err.Error(), "DSP_LAB_FILES_DIR") {
		t.Error(err)
	}
	o = options(t.TempDir(), 1)
	o.Profile = ""
	if err := Run(o, log); err == nil || !strings.Contains(err.Error(), "DSP_PROFILE") {
		t.Error(err)
	}
}

// seedTwo is a copy of configs/ with another seed.
func seedTwo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("../../../configs")); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "traffic.yaml")
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.Replace(data, []byte("\nseed: 1\n"), []byte("\nseed: 2\n"), 1)
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}
