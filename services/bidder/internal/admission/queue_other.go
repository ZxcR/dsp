//go:build !linux || (!amd64 && !arm64)

package admission

import (
	"net"
	"time"
)

type probe struct{}

func newProbe(net.Conn) *probe { return nil }

func (*probe) waited() (time.Duration, bool) { return 0, false }
