package profile

import (
	"math"
	"testing"
	"time"
)

func TestShowKey(t *testing.T) {
	at := time.UnixMilli(48 * 3_600_000) // hour 48
	for hours, window := range map[uint32]uint64{1: 48, 24: 2, 168: 0} {
		key, ok := ShowKey(math.MaxUint32, hours, at)
		if !ok || key != uint64(math.MaxUint32)<<32|window {
			t.Errorf("window of %d hours: key %x, %v", hours, key, ok)
		}
	}
	// The window changes with its first millisecond.
	before, _ := ShowKey(1, 24, at.Add(-time.Millisecond))
	after, _ := ShowKey(1, 24, at)
	if before == after {
		t.Error("two days share a window")
	}
	// The longest window does not overflow.
	if _, ok := ShowKey(1, math.MaxUint32, at); !ok {
		t.Error("the longest window was refused")
	}
	if _, ok := ShowKey(1, 0, at); ok {
		t.Error("a window of no length")
	}
}
