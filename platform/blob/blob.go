// Package blob is the object storage of the services: whole objects under
// slash-separated keys. The semantics are those S3 can provide; the only
// implementation so far is a directory.
package blob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
)

// Store keeps whole objects.
type Store interface {
	// Put writes the object from r. It appears complete or not at all, and an
	// existing object is replaced atomically.
	Put(ctx context.Context, key string, r io.Reader) error
	// Open reads an object. A missing one gives an error for which
	// errors.Is(err, ErrNotFound) holds.
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	// List returns the keys that start with prefix, sorted. An empty prefix
	// means all of them.
	List(ctx context.Context, prefix string) ([]string, error)
	// Delete removes an object. The absence of the object is not an error.
	Delete(ctx context.Context, key string) error
}

var (
	// ErrNotFound is the absence of an object.
	ErrNotFound = fs.ErrNotExist
	// ErrInvalidKey is a key or prefix that no object can have.
	ErrInvalidKey = errors.New("blob: invalid key")
)

// checkKey accepts "a/b/c": no empty, "." or ".." elements, no element that
// starts with a dot (those names are for unfinished files), no backslash or NUL.
func checkKey(key string) error {
	if !fs.ValidPath(key) || strings.ContainsAny(key, "\\\x00") ||
		strings.HasPrefix(key, ".") || strings.Contains(key, "/.") {
		return fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	return nil
}

// checkPrefix accepts the beginning of a valid key.
func checkPrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	// A prefix may end with "/" or in the middle of a name.
	if err := checkKey(strings.TrimSuffix(prefix, "/")); err != nil {
		return fmt.Errorf("%w: prefix %q", ErrInvalidKey, prefix)
	}
	return nil
}
