package snapshot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
)

const fileKey = "snapshots/7.pb.zst"

func sample() *dspv1.Snapshot {
	s := &dspv1.Snapshot{Version: 7, CreatedMs: 1_766_620_800_000,
		Offsets: []*dspv1.PartitionOffset{{Partition: 1, NextOffset: 42}}}
	for i := range 200 {
		s.Campaigns = append(s.Campaigns, &dspv1.Campaign{Id: uint32(i + 1), Timezone: "Europe/Moscow"})
	}
	return s
}

func marshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func compress(t *testing.T, raw []byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = enc.Close() }()
	return enc.EncodeAll(raw, nil)
}

// compressStream writes a frame that does not declare the size of its content.
func compressStream(t *testing.T, raw []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	enc, err := zstd.NewWriter(&out)
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range slices.Chunk(raw, 1<<10) {
		if _, err := enc.Write(chunk); err != nil {
			t.Fatal(err)
		}
		if err := enc.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	var h zstd.Header
	if err := h.Decode(out.Bytes()); err != nil || h.HasFCS {
		t.Fatalf("want a frame without content size, got HasFCS=%v, err=%v", h.HasFCS, err)
	}
	return out.Bytes()
}

func pointerTo(data []byte) pointer {
	sum := sha256.Sum256(data)
	return pointer{Version: 7, Path: fileKey, Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}
}

func newStore(t *testing.T) *blob.Dir {
	t.Helper()
	d, err := blob.NewDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func put(t *testing.T, s blob.Store, key string, data []byte) {
	t.Helper()
	if err := s.Put(context.Background(), key, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

// publish puts a file and a pointer; a nil file or pointer is left out.
func publish(t *testing.T, file, ptr []byte) *blob.Dir {
	t.Helper()
	d := newStore(t)
	if file != nil {
		put(t, d, fileKey, file)
	}
	if ptr != nil {
		put(t, d, pointerKey, ptr)
	}
	return d
}

func pointerJSON(t *testing.T, p pointer) []byte {
	t.Helper()
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLoad(t *testing.T) {
	want := sample()
	for name, file := range map[string][]byte{
		"with content size":    compress(t, marshal(t, want)),
		"without content size": compressStream(t, marshal(t, want)),
	} {
		t.Run(name, func(t *testing.T) {
			// A field added later must not break the reader.
			ptr := bytes.Replace(pointerJSON(t, pointerTo(file)), []byte("{"), []byte(`{"added_later":[1],`), 1)
			got, err := Load(context.Background(), publish(t, file, ptr), Limits{})
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, want) {
				t.Fatal("snapshot differs from the one written")
			}
		})
	}
}

func TestLoadNoSnapshot(t *testing.T) {
	// A file without a pointer: the writer has not finished its first snapshot.
	_, err := Load(context.Background(), publish(t, compress(t, marshal(t, sample())), nil), Limits{})
	if !errors.Is(err, ErrNone) {
		t.Fatalf("got %v, want ErrNone", err)
	}
}

func TestLoadBroken(t *testing.T) {
	raw := marshal(t, sample())
	good := compress(t, raw)
	edit := func(f func(*pointer)) []byte {
		p := pointerTo(good)
		f(&p)
		return pointerJSON(t, p)
	}
	flipped := bytes.Clone(good)
	flipped[len(flipped)/2] ^= 1
	otherVersion := sample()
	otherVersion.Version = 8

	// matching returns a file with the pointer that agrees with it.
	matching := func(file []byte) [2][]byte { return [2][]byte{file, pointerJSON(t, pointerTo(file))} }

	cases := map[string]struct {
		files [2][]byte // file, pointer
		want  string
	}{
		"pointer is empty":          {[2][]byte{good, {}}, "parse pointer"},
		"pointer is not JSON":       {[2][]byte{good, []byte("{\"version\":")}, "parse pointer"},
		"pointer has a tail":        {[2][]byte{good, append(edit(func(*pointer) {}), 'x')}, "parse pointer"},
		"pointer has a wrong type":  {[2][]byte{good, []byte(`{"version":"7"}`)}, "parse pointer"},
		"pointer is huge":           {[2][]byte{good, bytes.Repeat([]byte(" "), maxPointerBytes+1)}, "longer than"},
		"no version":                {[2][]byte{good, edit(func(p *pointer) { p.Version = 0 })}, "no version"},
		"no path":                   {[2][]byte{good, edit(func(p *pointer) { p.Path = "" })}, "has path"},
		"path leaves the storage":   {[2][]byte{good, edit(func(p *pointer) { p.Path = "../7.pb.zst" })}, "has path"},
		"path outside snapshots":    {[2][]byte{good, edit(func(p *pointer) { p.Path = "profiles/x" })}, "has path"},
		"path of another version":   {[2][]byte{good, edit(func(p *pointer) { p.Path = "snapshots/8.pb.zst" })}, "has path"},
		"path with a leading zero":  {[2][]byte{good, edit(func(p *pointer) { p.Path = "snapshots/07.pb.zst" })}, "has path"},
		"no size":                   {[2][]byte{good, edit(func(p *pointer) { p.Size = 0 })}, "size"},
		"negative size":             {[2][]byte{good, edit(func(p *pointer) { p.Size = -1 })}, "size"},
		"absurd size":               {[2][]byte{good, edit(func(p *pointer) { p.Size = 1 << 62 })}, "size"},
		"size too small":            {[2][]byte{good, edit(func(p *pointer) { p.Size-- })}, "size"},
		"size too large":            {[2][]byte{good, edit(func(p *pointer) { p.Size++ })}, "size"},
		"wrong sha256":              {[2][]byte{good, edit(func(p *pointer) { p.SHA256 = strings.Repeat("0", 64) })}, "sha256"},
		"upper case sha256":         {[2][]byte{good, edit(func(p *pointer) { p.SHA256 = strings.ToUpper(p.SHA256) })}, "sha256"},
		"no sha256":                 {[2][]byte{good, edit(func(p *pointer) { p.SHA256 = "" })}, "sha256"},
		"file is missing":           {[2][]byte{nil, edit(func(*pointer) {})}, "is missing"},
		"file is cut short":         {[2][]byte{good[:len(good)-3], edit(func(*pointer) {})}, "size"},
		"file is changed":           {[2][]byte{flipped, edit(func(*pointer) {})}, "sha256"},
		"not zstd":                  {matching([]byte("plain text, not a frame")), "decompress"},
		"frame is cut short":        {matching(good[:len(good)/2]), "decompress"},
		"frame is damaged":          {matching(flipped), "snapshot:"},
		"garbage after the frame":   {matching(append(bytes.Clone(good), "tail"...)), "decompress"},
		"frame of nothing":          {matching(compress(t, nil)), "version 0"},
		"not protobuf":              {matching(compress(t, []byte{0xff, 0xff, 0xff})), "parse"},
		"message is cut short":      {matching(compress(t, raw[:len(raw)-1])), "parse"},
		"version of the file":       {matching(compress(t, marshal(t, otherVersion))), "version 8"},
		"frame without size is cut": {matching(compressStream(t, raw)[:40]), "decompress"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s, err := Load(context.Background(), publish(t, c.files[0], c.files[1]), Limits{})
			if err == nil || s != nil {
				t.Fatalf("got %v, %v, want only an error", s, err)
			}
			if errors.Is(err, ErrNone) || errors.Is(err, blob.ErrNotFound) {
				t.Fatalf("a broken snapshot must not look like an absent one: %v", err)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %q does not say %q", err, c.want)
			}
		})
	}
}

func TestLoadLimits(t *testing.T) {
	const limit = 1 << 20
	bomb := make([]byte, 64<<20)
	for name, file := range map[string][]byte{
		"bomb with content size":    compress(t, bomb),
		"bomb without content size": compressStream(t, bomb),
	} {
		t.Run(name, func(t *testing.T) {
			store := publish(t, file, pointerJSON(t, pointerTo(file)))
			_, err := Load(context.Background(), store, Limits{MaxRawBytes: limit})
			if !errors.Is(err, zstd.ErrDecoderSizeExceeded) && !errors.Is(err, zstd.ErrWindowSizeExceeded) {
				t.Fatalf("got %v, want the size limit of the decoder", err)
			}
		})
	}
	t.Run("file over the limit", func(t *testing.T) {
		file := compress(t, marshal(t, sample()))
		store := publish(t, file, pointerJSON(t, pointerTo(file)))
		if _, err := Load(context.Background(), store, Limits{MaxFileBytes: int64(len(file))}); err != nil {
			t.Fatalf("a file of exactly the limit: %v", err)
		}
		if _, err := Load(context.Background(), store, Limits{MaxFileBytes: int64(len(file)) - 1}); err == nil {
			t.Fatal("want an error for a file over the limit")
		}
	})
}

// The object named by the pointer is there and agrees with it in everything but
// its name.
func TestLoadForeignPath(t *testing.T) {
	file := compress(t, marshal(t, sample()))
	p := pointerTo(file)
	p.Path = "profiles/x"
	store := publish(t, nil, pointerJSON(t, p))
	put(t, store, p.Path, file)
	if s, err := Load(context.Background(), store, Limits{}); err == nil || s != nil {
		t.Fatalf("got %v, %v, want only an error", s, err)
	}
}

// failing returns an error for one key, when it is opened or read.
type failing struct {
	blob.Store
	key    string
	onRead bool
}

var errStorage = errors.New("storage is down")

func (f failing) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if key != f.key {
		return f.Store.Open(ctx, key)
	}
	if f.onRead {
		return io.NopCloser(iotest.ErrReader(errStorage)), nil
	}
	return nil, errStorage
}

func TestLoadStorageError(t *testing.T) {
	file := compress(t, marshal(t, sample()))
	store := publish(t, file, pointerJSON(t, pointerTo(file)))
	for _, key := range []string{pointerKey, fileKey} {
		for _, onRead := range []bool{false, true} {
			_, err := Load(context.Background(), failing{store, key, onRead}, Limits{})
			if !errors.Is(err, errStorage) || errors.Is(err, ErrNone) {
				t.Errorf("%s, onRead=%v: got %v", key, onRead, err)
			}
		}
	}
}
