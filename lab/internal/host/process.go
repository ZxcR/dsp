package host

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"time"
	"unsafe"
)

// cpuSet is the affinity mask of the kernel, as in control.go.
type cpuSet [4096 / 64]uint64

// Confine keeps the whole process off the cores of avoid until restore. Threads
// made later inherit the mask; so do the programs it starts.
func Confine(avoid []int) (restore func(), err error) {
	var before cpuSet
	if _, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_GETAFFINITY, 0, unsafe.Sizeof(before),
		uintptr(unsafe.Pointer(&before))); errno != 0 {
		return nil, fmt.Errorf("cores of the process: %w", errno)
	}
	after := before
	for _, core := range avoid {
		if core >= 0 && core < len(after)*64 {
			after[core/64] &^= 1 << (core % 64)
		}
	}
	if after == (cpuSet{}) {
		return nil, errors.New("there are no other cores")
	}
	if err := setThreads(&after); err != nil {
		_ = setThreads(&before)
		return nil, err
	}
	return func() { _ = setThreads(&before) }, nil
}

// setThreads gives every thread of the process the mask. Twice: a thread may be
// made while the list is walked.
func setThreads(mask *cpuSet) error {
	for range 2 {
		tasks, err := os.ReadDir("/proc/self/task")
		if err != nil {
			return fmt.Errorf("threads of the process: %w", err)
		}
		for _, task := range tasks {
			id, err := strconv.Atoi(task.Name())
			if err != nil {
				continue
			}
			_, _, errno := syscall.RawSyscall(syscall.SYS_SCHED_SETAFFINITY, uintptr(id), unsafe.Sizeof(*mask),
				uintptr(unsafe.Pointer(mask)))
			// A thread that has ended meanwhile is no failure.
			if errno != 0 && errno != syscall.ESRCH {
				return fmt.Errorf("keep a thread on its cores: %w", errno)
			}
		}
	}
	return nil
}

// ProcessCPU is the processor time of this process since its start.
func ProcessCPU() (time.Duration, error) {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		return 0, err
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano()), nil
}
