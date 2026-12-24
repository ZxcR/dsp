//go:build linux && (amd64 || arm64)

package admission

import (
	"net"
	"syscall"
	"time"
	"unsafe"
)

// probe reads TCP_INFO of one connection without allocating per request.
type probe struct {
	raw  syscall.RawConn
	info syscall.TCPInfo
	size uint32
	err  syscall.Errno
	read func(fd uintptr)
}

func newProbe(conn net.Conn) *probe {
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil
	}
	p := &probe{raw: raw}
	p.read = func(fd uintptr) {
		p.size = syscall.SizeofTCPInfo
		_, _, p.err = syscall.Syscall6(syscall.SYS_GETSOCKOPT, fd, syscall.IPPROTO_TCP, syscall.TCP_INFO,
			uintptr(unsafe.Pointer(&p.info)), uintptr(unsafe.Pointer(&p.size)), 0)
	}
	return p
}

func (p *probe) waited() (time.Duration, bool) {
	// An older kernel may return a shorter structure.
	const need = uint32(unsafe.Offsetof(syscall.TCPInfo{}.Last_data_recv) + unsafe.Sizeof(uint32(0)))
	if err := p.raw.Control(p.read); err != nil || p.err != 0 || p.size < need {
		return 0, false
	}
	return time.Duration(p.info.Last_data_recv) * time.Millisecond, true
}
