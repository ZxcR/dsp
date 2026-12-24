package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestCurrent(t *testing.T) {
	ctx := context.Background()
	store := newStore(t)
	if _, err := Current(ctx, store, Limits{}); !errors.Is(err, ErrNone) {
		t.Fatal("want ErrNone, got", err)
	}
	// The file of the snapshot is not there: only the pointer is read.
	p, err := json.Marshal(pointerTo([]byte("x")))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, pointerKey, bytes.NewReader(p)); err != nil {
		t.Fatal(err)
	}
	if v, err := Current(ctx, store, Limits{}); err != nil || v != 7 {
		t.Fatal(v, err)
	}
	if err := store.Put(ctx, pointerKey, bytes.NewReader([]byte("{"))); err != nil {
		t.Fatal(err)
	}
	if _, err := Current(ctx, store, Limits{}); err == nil || errors.Is(err, ErrNone) {
		t.Fatal("a broken pointer:", err)
	}
}
