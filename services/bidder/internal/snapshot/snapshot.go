// Package snapshot reads the campaign snapshot published in the object storage.
// The layout of the files is docs/decisions/012-snapshot-files.md.
package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
)

const pointerKey = "snapshots/current.json"

// Default limits, far above a snapshot of 50 000 campaigns. They bound the
// compressed file and the protobuf bytes, not the memory of the parsed message:
// a tiny file of empty campaigns can still take hundreds of megabytes.
const (
	defaultMaxFileBytes = 128 << 20
	defaultMaxRawBytes  = 256 << 20
	maxPointerBytes     = 64 << 10
)

// ErrNone means that no snapshot has been published yet: there is no pointer.
// Every other error of Load is a broken snapshot or a failing storage.
var ErrNone = errors.New("snapshot: none published yet")

// Limits bound what Load reads. A zero or negative value means the default.
type Limits struct {
	MaxFileBytes int64 // compressed file
	MaxRawBytes  int64 // after decompression
}

type pointer struct {
	Version uint64 `json:"version"`
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

// Load returns the current snapshot. Size and checksum are verified before the
// file is decompressed, the version after it.
func Load(ctx context.Context, store blob.Store, limits Limits) (*dspv1.Snapshot, error) {
	if limits.MaxFileBytes <= 0 {
		limits.MaxFileBytes = defaultMaxFileBytes
	}
	if limits.MaxRawBytes <= 0 {
		limits.MaxRawBytes = defaultMaxRawBytes
	}
	p, err := readPointer(ctx, store, limits.MaxFileBytes)
	if err != nil {
		return nil, err
	}
	data, err := read(ctx, store, p.Path, p.Size)
	if errors.Is(err, blob.ErrNotFound) {
		// Not wrapped: a pointer without its file is not an absent snapshot.
		return nil, fmt.Errorf("snapshot: file %q of version %d is missing", p.Path, p.Version)
	}
	if err != nil {
		return nil, fmt.Errorf("snapshot: read %q: %w", p.Path, err)
	}
	if int64(len(data)) != p.Size {
		return nil, fmt.Errorf("snapshot: %q has a size other than %d", p.Path, p.Size)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != p.SHA256 {
		return nil, fmt.Errorf("snapshot: %q has a wrong sha256", p.Path)
	}
	raw, err := decompress(data, limits.MaxRawBytes)
	if err != nil {
		return nil, fmt.Errorf("snapshot: decompress %q: %w", p.Path, err)
	}
	s := new(dspv1.Snapshot)
	if err := proto.Unmarshal(raw, s); err != nil {
		return nil, fmt.Errorf("snapshot: parse %q: %w", p.Path, err)
	}
	if s.Version != p.Version {
		return nil, fmt.Errorf("snapshot: %q has version %d, the pointer says %d", p.Path, s.Version, p.Version)
	}
	return s, nil
}

func readPointer(ctx context.Context, store blob.Store, maxFile int64) (pointer, error) {
	var p pointer
	data, err := read(ctx, store, pointerKey, maxPointerBytes)
	if errors.Is(err, blob.ErrNotFound) {
		return p, ErrNone
	}
	if err != nil {
		return p, fmt.Errorf("snapshot: read pointer: %w", err)
	}
	if len(data) > maxPointerBytes {
		return p, fmt.Errorf("snapshot: pointer is longer than %d bytes", maxPointerBytes)
	}
	if err := json.Unmarshal(data, &p); err != nil {
		return p, fmt.Errorf("snapshot: parse pointer: %w", err)
	}
	switch {
	case p.Version == 0:
		return p, errors.New("snapshot: pointer has no version")
	case p.Path != fmt.Sprintf("snapshots/%d.pb.zst", p.Version):
		return p, fmt.Errorf("snapshot: pointer of version %d has path %q", p.Version, p.Path)
	case p.Size <= 0 || p.Size > maxFile:
		return p, fmt.Errorf("snapshot: pointer has size %d, want 1..%d", p.Size, maxFile)
	}
	return p, nil
}

// read returns at most limit+1 bytes of an object, so that the caller can tell
// a longer one.
func read(ctx context.Context, store blob.Store, key string, limit int64) (data []byte, err error) {
	r, err := store.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	return io.ReadAll(io.LimitReader(r, limit+1))
}

func decompress(data []byte, limit int64) ([]byte, error) {
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(limit)))
	if err != nil {
		return nil, err
	}
	defer d.Close()
	return d.DecodeAll(data, nil)
}

// Current returns the version the pointer names, without reading the file of
// the snapshot, so that a reader can poll for a new one. The errors are those
// of Load: ErrNone while nothing is published.
func Current(ctx context.Context, store blob.Store, limits Limits) (uint64, error) {
	if limits.MaxFileBytes <= 0 {
		limits.MaxFileBytes = defaultMaxFileBytes
	}
	p, err := readPointer(ctx, store, limits.MaxFileBytes)
	if err != nil {
		return 0, err
	}
	return p.Version, nil
}
