package host

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// The control calculation: the same work on each of the cores at once, a few
// times. It shows a machine that became slower or faster between two moments,
// for example by heat.
const (
	controlRounds = 5
	controlBlock  = 64 << 10
	controlBlocks = 4000 // about 0.1 s of one core a round
)

// Control returns the speed of the cores in blocks a second, the median of the
// rounds.
func Control(ctx context.Context, cores []int, now func() time.Time) (float64, error) {
	if len(cores) == 0 {
		return 0, errors.New("control calculation: no cores")
	}
	var rates []float64
	for range controlRounds {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		start := now()
		failed := make([]error, len(cores))
		var all sync.WaitGroup
		for i, core := range cores {
			all.Go(func() { failed[i] = work(core) })
		}
		all.Wait()
		if err := errors.Join(failed...); err != nil {
			return 0, fmt.Errorf("control calculation: %w", err)
		}
		took := now().Sub(start)
		if took <= 0 {
			return 0, errors.New("control calculation: the clock did not move")
		}
		rates = append(rates, float64(controlBlocks*len(cores))/took.Seconds())
	}
	slices.Sort(rates)
	return rates[len(rates)/2], nil
}

// work hashes on one core. Its goroutine is never unlocked from the thread, so
// the thread with its affinity ends with it.
func work(core int) error {
	runtime.LockOSThread()
	var mask [4096 / 64]uint64
	if core < 0 || core >= 64*len(mask) {
		return fmt.Errorf("no core %d", core)
	}
	mask[core/64] = 1 << (core % 64)
	if _, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_SETAFFINITY, 0,
		unsafe.Sizeof(mask), uintptr(unsafe.Pointer(&mask))); errno != 0 {
		return fmt.Errorf("run on core %d: %w", core, errno)
	}
	block := make([]byte, controlBlock)
	for i := range controlBlocks {
		block[0] = byte(i)
		sum := sha256.Sum256(block)
		block[1] = sum[0]
	}
	return nil
}
