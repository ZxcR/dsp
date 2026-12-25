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

// The control calculation: each core hashes the same small chunk of work over
// and over for some seconds. It shows a machine that became slower or faster
// between two moments, for example by heat or by a core that moved to another
// physical one.
//
// The speed of a core is a chunk over the 25th percentile of the chunk times.
// The percentile was chosen by measurement (task 108): calls of 10 s on a
// loaded machine differed by less than 2 % with it, while the mean differed by
// 12 %. It does not see a neighbour that takes some time slices of a core:
// that is what the check of the foreign load is for.
const (
	controlSpan  = 8 * time.Second
	controlBlock = 64 << 10
	controlChunk = 100 // blocks, a few milliseconds of one core
)

// Speed is that of the cores together, in blocks a second.
type Speed struct {
	Rate float64 // by the 25th percentile: the one that is judged
	// Median is by the median chunk, for a person to compare.
	Median float64
}

// Control measures the speed of the cores. The clock is read by the cores at
// once.
func Control(ctx context.Context, cores []int, now func() time.Time) (Speed, error) {
	if len(cores) == 0 {
		return Speed{}, errors.New("control calculation: no cores")
	}
	chunks := make([][]time.Duration, len(cores))
	failed := make([]error, len(cores))
	start := now()
	var all sync.WaitGroup
	for i, core := range cores {
		all.Go(func() { chunks[i], failed[i] = work(ctx, core, start, now) })
	}
	all.Wait()
	if err := ctx.Err(); err != nil {
		return Speed{}, err
	}
	if err := errors.Join(failed...); err != nil {
		return Speed{}, fmt.Errorf("control calculation: %w", err)
	}
	return controlRate(chunks)
}

// controlRate turns the chunk times of each core into blocks a second.
func controlRate(cores [][]time.Duration) (Speed, error) {
	var out Speed
	for _, chunks := range cores {
		sorted := slices.Sorted(slices.Values(chunks))
		if len(sorted) == 0 || sorted[len(sorted)/4] <= 0 {
			return Speed{}, errors.New("control calculation: the clock did not move")
		}
		out.Rate += controlChunk / sorted[len(sorted)/4].Seconds()
		out.Median += controlChunk / sorted[len(sorted)/2].Seconds()
	}
	return out, nil
}

// work hashes on one core and returns the time of each chunk. Its goroutine is
// never unlocked from the thread, so the thread with its affinity ends with it.
func work(ctx context.Context, core int, start time.Time, now func() time.Time) ([]time.Duration, error) {
	runtime.LockOSThread()
	var mask [4096 / 64]uint64
	if core < 0 || core >= 64*len(mask) {
		return nil, fmt.Errorf("no core %d", core)
	}
	mask[core/64] = 1 << (core % 64)
	if _, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_SETAFFINITY, 0,
		unsafe.Sizeof(mask), uintptr(unsafe.Pointer(&mask))); errno != 0 {
		return nil, fmt.Errorf("run on core %d: %w", core, errno)
	}
	block := make([]byte, controlBlock)
	var chunks []time.Duration
	for last := start; last.Sub(start) < controlSpan && ctx.Err() == nil; {
		for i := range controlChunk {
			block[0] = byte(i)
			sum := sha256.Sum256(block)
			block[1] = sum[0]
		}
		at := now()
		chunks = append(chunks, at.Sub(last))
		last = at
	}
	return chunks, nil
}
