package snapfile

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
)

func snapshot(version uint64, campaign uint32) *dspv1.Snapshot {
	return &dspv1.Snapshot{Version: version, CreatedMs: int64(version), Campaigns: []*dspv1.Campaign{{Id: campaign}}}
}

func publish(t *testing.T, root string, version uint64, campaign uint32) Pointer {
	t.Helper()
	p, err := Publish(root, snapshot(version, campaign))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func read(t *testing.T, root string) (Pointer, *dspv1.Snapshot) {
	t.Helper()
	p, s, err := Read(root)
	if err != nil {
		t.Fatal(err)
	}
	return p, s
}

func TestPublishAndRead(t *testing.T) {
	root := t.TempDir()
	if _, _, err := Read(root); !errors.Is(err, ErrNoSnapshot) {
		t.Fatal(err)
	}
	p := publish(t, root, 100, 1)
	_, s := read(t, root)
	if !proto.Equal(s, snapshot(100, 1)) || p.Path != "snapshots/100.pb.zst" {
		t.Fatal(s, p)
	}
	// The format of decision 012.
	text, err := os.ReadFile(filepath.Join(root, "snapshots", "current.json"))
	if err != nil {
		t.Fatal(err)
	}
	packed, err := os.ReadFile(filepath.Join(root, p.Path))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(packed)
	want := `{"version":100,"path":"snapshots/100.pb.zst","size":` + strconv.Itoa(len(packed)) +
		`,"sha256":"` + hex.EncodeToString(sum[:]) + `"}`
	if string(text) != want {
		t.Errorf("pointer %s, want %s", text, want)
	}
	info, err := os.Stat(filepath.Join(root, p.Path))
	if err != nil || info.Mode().Perm() != 0o644 {
		t.Errorf("mode %v %v", info.Mode(), err)
	}
	// The version grows even if the clock does not.
	for _, version := range []uint64{100, 50} {
		last, _ := read(t, root)
		if p := publish(t, root, version, 2); p.Version != last.Version+1 {
			t.Errorf("version %d after %d", p.Version, last.Version)
		}
	}
	if _, s := read(t, root); s.Version != 102 {
		t.Error(s.Version)
	}
}

// A writer that stops between the two files leaves the reader the old snapshot:
// the pointer changes last.
func TestPointerChangesLast(t *testing.T) {
	root := t.TempDir()
	publish(t, root, 100, 1)

	var order []string
	t.Cleanup(func() { rename = os.Rename })
	rename = func(from, to string) error {
		order = append(order, filepath.Base(to))
		if filepath.Base(to) == pointerName {
			return errors.New("killed")
		}
		return os.Rename(from, to)
	}
	if _, err := Publish(root, snapshot(200, 2)); err == nil {
		t.Fatal("no error")
	}
	if strings.Join(order, " ") != "200.pb.zst current.json" {
		t.Errorf("order %v", order)
	}
	if p, s := read(t, root); p.Version != 100 || s.Campaigns[0].Id != 1 {
		t.Errorf("read %v", s)
	}
	entries, err := os.ReadDir(filepath.Join(root, "snapshots"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), "tmp-") {
			t.Errorf("left %s", e.Name())
		}
	}

	rename = os.Rename
	publish(t, root, 200, 3)
	if _, s := read(t, root); s.Campaigns[0].Id != 3 {
		t.Errorf("read %v", s)
	}
}

// A reader during repeated writes of two writers never sees a mix.
func TestReadWhileWriting(t *testing.T) {
	root := t.TempDir()
	publish(t, root, 1, 1)
	var writers sync.WaitGroup
	for range 2 {
		writers.Go(func() {
			for range 30 {
				if _, err := Publish(root, snapshot(1, 1)); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { writers.Wait(); close(done) }()
	for {
		// A reader that lags by Keep versions finds its file removed and reads
		// the pointer again; anything else is an error.
		if _, _, err := Read(root); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
		select {
		case <-done:
			if p, _ := read(t, root); p.Version != 61 {
				t.Errorf("version %d", p.Version)
			}
			return
		default:
		}
	}
}

// The next write removes the temporary files of a killed writer and no others.
func TestRemovesLeftovers(t *testing.T) {
	root := t.TempDir()
	folder := filepath.Join(root, "snapshots")
	publish(t, root, 1, 1)

	// A killed writer: the file is written and never renamed.
	var left string
	t.Cleanup(func() { rename = os.Rename })
	rename = func(from, _ string) error {
		data, err := os.ReadFile(from)
		left = filepath.Join(folder, filepath.Base(from))
		return errors.Join(err, errors.New("killed"), os.WriteFile(left+"0", data, 0o600))
	}
	if _, err := Publish(root, snapshot(2, 1)); err == nil {
		t.Fatal("no error")
	}
	rename = os.Rename
	ours := []string{filepath.Base(left) + "0", tempPrefix + "current.json.123"}
	others := []string{
		".current.json.tmp-123", ".2.pb.zst.tmp-9", ".tmp-7", "notes.txt",
		tempPrefix + "notes.txt.1", tempPrefix + "2.pb.zst.bak", "x" + tempPrefix + "current.json.1",
	}
	for _, name := range append(others, ours[1]) {
		if err := os.WriteFile(filepath.Join(folder, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(folder, ours[0])); err != nil {
		t.Fatal(err)
	}
	publish(t, root, 3, 1)
	for _, name := range ours {
		if _, err := os.Stat(filepath.Join(folder, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s stays: %v", name, err)
		}
	}
	for _, name := range others {
		if _, err := os.Stat(filepath.Join(folder, name)); err != nil {
			t.Errorf("%s is removed: %v", name, err)
		}
	}
}

func TestKeepsTen(t *testing.T) {
	root := t.TempDir()
	for v := range uint64(15) {
		publish(t, root, v+1, 1)
	}
	found, err := filepath.Glob(filepath.Join(root, "snapshots", "*.pb.zst"))
	if err != nil || len(found) != Keep {
		t.Fatal(len(found), err)
	}
	for v := uint64(6); v <= 15; v++ {
		if _, err := os.Stat(filepath.Join(root, "snapshots", strconv.FormatUint(v, 10)+".pb.zst")); err != nil {
			t.Error(err)
		}
	}
}

func TestSpoiledFiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spoil func(t *testing.T, p *Pointer, data []byte) []byte
		want  string
	}{
		{"a byte of the file", func(_ *testing.T, _ *Pointer, d []byte) []byte { d[len(d)-1] ^= 1; return d }, "size or sum"},
		{"a cut file", func(_ *testing.T, _ *Pointer, d []byte) []byte { return d[:len(d)-1] }, "size or sum"},
		{"another size", func(_ *testing.T, p *Pointer, d []byte) []byte { p.Size++; return d }, "size or sum"},
		{"another version", func(_ *testing.T, p *Pointer, d []byte) []byte { p.Version++; return d }, "path"},
		{"not zstd", func(_ *testing.T, p *Pointer, _ []byte) []byte {
			d := []byte("junk")
			sum := sha256.Sum256(d)
			p.Size, p.SHA256 = int64(len(d)), hex.EncodeToString(sum[:])
			return d
		}, "unpack"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			p := publish(t, root, 100, 1)
			file := filepath.Join(root, p.Path)
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			data = tc.spoil(t, &p, data)
			text, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(os.WriteFile(file, data, 0o600),
				os.WriteFile(filepath.Join(root, "snapshots", pointerName), text, 0o600)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := Read(root); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
	// A broken pointer stops the writer too: it would lose the version.
	root := t.TempDir()
	publish(t, root, 100, 1)
	if err := os.WriteFile(filepath.Join(root, "snapshots", pointerName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Publish(root, snapshot(200, 1)); err == nil {
		t.Error("published over a broken pointer")
	}
}
