package admission

import (
	"context"
	"net"
	"time"
)

// How long a request waited before the handler saw it cannot be told by
// net/http: a goroutine that waits for a processor has not read the request yet,
// so no hook of the server has run (docs/decisions/011, "Очередь"). The kernel
// knows when the data came: TCP_INFO, tcpi_last_data_recv.
//
// What this number is, and is not:
//   - it is the age of the last data segment of the connection, not of the first
//     byte of the request. A body that comes in parts after the headers makes
//     the request look younger, and so does the next request of a client that
//     pipelines; exchanges do neither with requests of 2 KB;
//   - its step is that of the kernel clock, 4 ms with CONFIG_HZ=250 (WSL2): the
//     value is 4 ms times the number of ticks between the two moments. With
//     queue_limit_ms = 5 a request that waited up to 4 ms is never shed, one
//     that waited 8 ms or more always is, and in between it depends on where the
//     ticks fall.

type connKey struct{}

// ConnContext is for http.Server.ConnContext: it keeps in the context what
// Waited needs. HTTP/1 serves the requests of a connection one at a time, so
// what is kept is not shared between requests.
func ConnContext(ctx context.Context, conn net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, newProbe(conn))
}

// Waited returns the time since the data of the request of ctx came to the
// kernel. ok is false when that cannot be told: not Linux, not a socket or a
// failed call.
func Waited(ctx context.Context) (waited time.Duration, ok bool) {
	p, _ := ctx.Value(connKey{}).(*probe)
	if p == nil {
		return 0, false
	}
	return p.waited()
}
