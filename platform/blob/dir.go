package blob

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"
	"time"
)

// Dir is a Store in a directory. Nothing outside the directory is reachable
// through it, not even by symbolic links.
//
// Unlike S3, a key cannot be both an object and the beginning of another key:
// "a" and "a/b" do not fit together, and Delete leaves the emptied folders, so
// "a" stays unusable after "a/b" is deleted. A process killed during Put can
// leave a hidden temporary file; it never shows as an object, and RemoveTemp
// removes it.
type Dir struct {
	root *os.Root
	// The rename that publishes an object. Changed by tests only.
	rename func(oldname, newname string) error
}

var _ Store = (*Dir)(nil)

// NewDir opens an existing directory.
func NewDir(dir string) (*Dir, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("blob: open root: %w", err)
	}
	return &Dir{root: root, rename: root.Rename}, nil
}

// Close releases the directory.
func (d *Dir) Close() error { return d.root.Close() }

// The names of unfinished files; no key can have such a name.
const tempPrefix = ".tmp-"

// Put writes a hidden file beside the target, so that the rename stays within
// one file system even when folders are separate volumes. ctx is checked
// between reads; a reader that blocks is not interrupted.
func (d *Dir) Put(ctx context.Context, key string, r io.Reader) (err error) {
	if err := checkKey(key); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = fmt.Errorf("blob: put %q: %w", key, err)
		}
	}()
	dir := path.Dir(key)
	if err := d.root.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := path.Join(dir, tempPrefix+rand.Text())
	f, err := d.root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close() // a second close after success below is harmless
			_ = d.root.Remove(tmp)
		}
	}()
	// Held until the file is closed, or the process dies: RemoveTemp leaves a
	// locked file alone, however long ago it was written to.
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	if _, err := io.Copy(f, ctxReader{ctx, r}); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Renamed before the close, which releases the lock.
	if err := d.rename(tmp, key); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// The rename and any new folders must survive a power failure. An error
	// here leaves the object visible but not known to be durable.
	for ; ; dir = path.Dir(dir) {
		if err := d.syncDir(dir); err != nil {
			return err
		}
		if dir == "." {
			return nil
		}
	}
}

func (d *Dir) syncDir(name string) error {
	f, err := d.root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Delete removes the object and keeps its folder. A folder is not an object and
// stays.
func (d *Dir) Delete(ctx context.Context, key string) (err error) {
	if err := checkKey(key); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = fmt.Errorf("blob: delete %q: %w", key, err)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := d.root.Lstat(key)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || (err == nil && info.IsDir()) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := d.root.Remove(key); err != nil {
		if errors.Is(err, fs.ErrNotExist) { // deleted meanwhile
			return nil
		}
		return err
	}
	return d.syncDir(path.Dir(key))
}

// RemoveTemp removes the temporary files that killed writers left and that were
// last written more than olderThan ago, and returns how many. The file of a Put
// that still runs, in this process or another, is kept. olderThan must be
// positive: a file that was just created is not locked yet.
func (d *Dir) RemoveTemp(ctx context.Context, olderThan time.Duration) (removed int, err error) {
	if olderThan <= 0 {
		return 0, fmt.Errorf("blob: remove temporary files: age %v is not positive", olderThan)
	}
	err = fs.WalkDir(d.root.FS(), ".", func(name string, e fs.DirEntry, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) { // a writer renamed or removed it
				return nil
			}
			return err
		}
		if !e.Type().IsRegular() || !strings.HasPrefix(e.Name(), tempPrefix) {
			return nil
		}
		gone, err := d.removeAbandoned(name, olderThan)
		if gone {
			removed++
		}
		return err
	})
	if err != nil {
		return removed, fmt.Errorf("blob: remove temporary files: %w", err)
	}
	return removed, nil
}

func (d *Dir) removeAbandoned(name string, olderThan time.Duration) (bool, error) {
	f, err := d.root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || time.Since(info.ModTime()) <= olderThan {
		return false, err
	}
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) { // its Put still runs
		return false, nil
	}
	if err != nil {
		return false, err
	}
	err = d.root.Remove(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// Open returns the object. The reader keeps seeing the same content even if the
// object is replaced meanwhile.
func (d *Dir) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("blob: open %q: %w", key, err)
	}
	// Non-blocking, so that a named pipe put into the folder does not hang us.
	f, err := d.root.OpenFile(key, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ENOTDIR) { // a parent of the key is an object
			err = ErrNotFound
		}
		return nil, fmt.Errorf("blob: open %q: %w", key, err)
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = ErrNotFound // a folder is not an object
	}
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("blob: open %q: %w", key, err)
	}
	return f, nil
}

// List walks the folder that the prefix names. Symbolic links are not listed.
func (d *Dir) List(ctx context.Context, prefix string) ([]string, error) {
	if err := checkPrefix(prefix); err != nil {
		return nil, err
	}
	start := "."
	if i := strings.LastIndexByte(prefix, '/'); i >= 0 {
		start = prefix[:i]
	}
	var keys []string
	info, err := d.root.Stat(start)
	switch {
	case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("blob: list %q: %w", prefix, err)
	case !info.IsDir():
		return nil, nil
	}
	err = fs.WalkDir(d.root.FS(), start, func(name string, e fs.DirEntry, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err != nil {
			// A writer removed or renamed it while we walked.
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if name != "." && strings.HasPrefix(e.Name(), ".") {
			if e.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if e.Type().IsRegular() && strings.HasPrefix(name, prefix) && checkKey(name) == nil {
			keys = append(keys, name)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("blob: list %q: %w", prefix, err)
	}
	slices.Sort(keys)
	return keys, nil
}
