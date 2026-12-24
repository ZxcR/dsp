// Package snapfile writes and reads the files of a campaign snapshot
// (docs/decisions/012-snapshot-files.md): snapshots/<version>.pb.zst and the
// pointer snapshots/current.json. The data file is complete on disk before the
// pointer names it.
package snapfile

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
)

const (
	dir         = "snapshots"
	pointerName = "current.json"
	suffix      = ".pb.zst"
	// Keep is how many snapshots stay.
	Keep = 10
	// tempPrefix marks the temporary files of this writer.
	tempPrefix = ".lab-tmp-"
	// maxBytes limits a snapshot before and after unpacking.
	maxBytes = 512 << 20
)

// ErrNoSnapshot means that there is no pointer: nothing was written yet.
var ErrNoSnapshot = errors.New("snapfile: no snapshot yet")

// Pointer is snapshots/current.json.
type Pointer struct {
	Version uint64 `json:"version"`
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

// rename is replaced by tests to fail between the two files.
var rename = os.Rename

// Publish writes the snapshot under root. Its version is raised above the one of
// the pointer if needed, in snap too. One writer works at a time.
func Publish(root string, snap *dspv1.Snapshot) (Pointer, error) {
	folder := filepath.Join(root, dir)
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return Pointer{}, fmt.Errorf("snapfile: %w", err)
	}
	unlock, err := lock(folder)
	if err != nil {
		return Pointer{}, fmt.Errorf("snapfile: lock: %w", err)
	}
	defer unlock()
	if err := removeLeftovers(folder); err != nil {
		return Pointer{}, fmt.Errorf("snapfile: files of a killed writer: %w", err)
	}

	old, err := readPointer(root)
	switch {
	case errors.Is(err, ErrNoSnapshot):
	case err != nil:
		return Pointer{}, err
	case snap.Version <= old.Version:
		if old.Version == math.MaxUint64 {
			return Pointer{}, errors.New("snapfile: no version above the current one")
		}
		snap.Version = old.Version + 1
	}

	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(snap)
	if err != nil {
		return Pointer{}, fmt.Errorf("snapfile: %w", err)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return Pointer{}, fmt.Errorf("snapfile: %w", err)
	}
	packed := enc.EncodeAll(raw, nil) // one frame
	if err := enc.Close(); err != nil {
		return Pointer{}, fmt.Errorf("snapfile: %w", err)
	}
	if len(raw) > maxBytes || len(packed) > maxBytes {
		return Pointer{}, errors.New("snapfile: the snapshot is too large")
	}

	sum := sha256.Sum256(packed)
	name := strconv.FormatUint(snap.Version, 10) + suffix
	p := Pointer{Version: snap.Version, Path: dir + "/" + name, Size: int64(len(packed)), SHA256: hex.EncodeToString(sum[:])}
	if err := write(folder, name, packed); err != nil {
		return Pointer{}, fmt.Errorf("snapfile: snapshot: %w", err)
	}
	text, err := json.Marshal(p)
	if err != nil {
		return Pointer{}, fmt.Errorf("snapfile: %w", err)
	}
	if err := write(folder, pointerName, text); err != nil {
		return Pointer{}, fmt.Errorf("snapfile: pointer: %w", err)
	}
	// The snapshot is published; a failure to remove old ones is reported with
	// the pointer.
	if err := prune(folder, p.Version); err != nil {
		return p, fmt.Errorf("snapfile: published, but old files stay: %w", err)
	}
	return p, nil
}

// Read checks the size and the sum before unpacking and the version after.
func Read(root string) (Pointer, *dspv1.Snapshot, error) {
	p, err := readPointer(root)
	if err != nil {
		return Pointer{}, nil, err
	}
	if p.Path != dir+"/"+strconv.FormatUint(p.Version, 10)+suffix {
		return p, nil, errors.New("snapfile: the path of the pointer does not fit its version")
	}
	packed, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(p.Path)))
	if err != nil {
		return p, nil, fmt.Errorf("snapfile: %w", err)
	}
	sum := sha256.Sum256(packed)
	if int64(len(packed)) != p.Size || hex.EncodeToString(sum[:]) != p.SHA256 {
		return p, nil, errors.New("snapfile: size or sum of the snapshot differs from the pointer")
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(maxBytes), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return p, nil, fmt.Errorf("snapfile: %w", err)
	}
	defer dec.Close()
	raw, err := dec.DecodeAll(packed, nil)
	if err != nil {
		return p, nil, fmt.Errorf("snapfile: unpack: %w", err)
	}
	snap := &dspv1.Snapshot{}
	if err := proto.Unmarshal(raw, snap); err != nil {
		return p, nil, fmt.Errorf("snapfile: %w", err)
	}
	if snap.Version != p.Version {
		return p, nil, errors.New("snapfile: the version of the snapshot differs from the pointer")
	}
	return p, snap, nil
}

func readPointer(root string) (Pointer, error) {
	text, err := os.ReadFile(filepath.Join(root, dir, pointerName))
	if errors.Is(err, fs.ErrNotExist) {
		return Pointer{}, ErrNoSnapshot
	}
	if err != nil {
		return Pointer{}, fmt.Errorf("snapfile: %w", err)
	}
	var p Pointer
	if err := json.Unmarshal(text, &p); err != nil || p.Version == 0 {
		return Pointer{}, errors.New("snapfile: the pointer " + pointerName + " is broken")
	}
	return p, nil
}

// leftover is a temporary name of write: the mark, the file it was for and the
// digits of os.CreateTemp.
var leftover = regexp.MustCompile(`^` + regexp.QuoteMeta(tempPrefix) +
	`(current\.json|[0-9]+\.pb\.zst)\.[0-9]+$`)

// removeLeftovers deletes what a killed writer left. Call it under the lock:
// then nobody writes these files. Names of others stay.
func removeLeftovers(folder string) error {
	entries, err := os.ReadDir(folder)
	if err != nil {
		return err
	}
	var failed []error
	for _, e := range entries {
		if e.Type().IsRegular() && leftover.MatchString(e.Name()) {
			failed = append(failed, os.Remove(filepath.Join(folder, e.Name())))
		}
	}
	return errors.Join(failed...)
}

// write puts data under name: a temporary file, fsync, rename, fsync of the
// folder.
func write(folder, name string, data []byte) (err error) {
	f, err := os.CreateTemp(folder, tempPrefix+name+".*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	// The reader is another program with another user.
	if err := f.Chmod(0o644); err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := rename(f.Name(), filepath.Join(folder, name)); err != nil {
		return err
	}
	d, err := os.Open(folder)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func lock(folder string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(folder, ".lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() { _ = f.Close() }, nil
}

// prune keeps the Keep newest snapshots, the current one among them.
func prune(folder string, current uint64) error {
	entries, err := os.ReadDir(folder)
	if err != nil {
		return err
	}
	var versions []uint64
	for _, e := range entries {
		text, ok := strings.CutSuffix(e.Name(), suffix)
		v, err := strconv.ParseUint(text, 10, 64)
		if ok && err == nil && v < current {
			versions = append(versions, v)
		}
	}
	slices.SortFunc(versions, func(a, b uint64) int { return cmp.Compare(b, a) })
	var failed []error
	for i, v := range versions {
		if i >= Keep-1 {
			failed = append(failed, os.Remove(filepath.Join(folder, strconv.FormatUint(v, 10)+suffix)))
		}
	}
	return errors.Join(failed...)
}
