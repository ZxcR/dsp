package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/admission"
	"dsp-lab/services/bidder/internal/httpapi"
)

const (
	// A client that sends its headers slowly holds no place among the requests
	// in work, only a connection. The reading of a body is bounded by the
	// handler, with tmax_default_ms.
	readHeaderTimeout = 5 * time.Second
	// Exchanges keep their connections: longer than their pauses.
	idleTimeout    = 2 * time.Minute
	writeTimeout   = time.Second
	maxHeaderBytes = 16 << 10

	// What platform/obs may still take after the work has returned: the admin
	// server and the profiles sent to Pyroscope.
	closeReserve = 7*time.Second + pollerWait
)

var errCut = errors.New("requests in work were cut: they did not finish in time")

// drainPlan splits bidder.drain_s (TZ 6.1, "Остановка"): pause is how long
// requests are still taken after the stop, grace is how long those in work may
// take after that. What is left is closeReserve.
func drainPlan(drain time.Duration) (pause, grace time.Duration, err error) {
	pause = drain / 3
	grace = drain - pause - closeReserve
	if grace < time.Second {
		return 0, 0, errors.New("bidder.drain_s: want at least 13")
	}
	return pause, grace, nil
}

func newServer(h *httpapi.Handler, errs *obs.Throttle, delay time.Duration) *http.Server {
	return &http.Server{
		Handler:           h,
		ConnContext:       admission.ConnContext,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		WriteTimeout:      writeTimeout + delay,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          log.New(serverErrors{errs}, "", 0),
	}
}

// serverErrors replaces what net/http would log: its texts may name the address
// of a client (I9). What is kept is the kind of the error and its cause, from
// closed lists of constant texts.
type serverErrors struct{ errs *obs.Throttle }

// Parts of the texts of net/http, and what is logged for them. Each kind has a
// message of its own, so that a frequent one does not hide the others.
var serverErrorKinds = []struct{ part, message string }{
	{"Accept error", "http server cannot accept connections"},
	{"superfluous response.WriteHeader", "http server: a status written twice"},
	{"panic serving", "http server: a panic outside the handler of bids"},
}

// Causes that tell what to do; their texts carry no data.
var serverErrorCauses = []syscall.Errno{
	syscall.ENFILE, syscall.EMFILE, // ENFILE first: its text begins with that of EMFILE
	syscall.ENOBUFS, syscall.ENOMEM, syscall.ECONNABORTED, syscall.ECONNRESET,
}

func (e serverErrors) Write(p []byte) (int, error) {
	text := string(p)
	message, cause := "http server error", "other"
	for _, k := range serverErrorKinds {
		if strings.Contains(text, k.part) {
			message = k.message
			break
		}
	}
	for _, errno := range serverErrorCauses {
		if strings.Contains(text, errno.Error()) {
			cause = errno.Error()
			break
		}
	}
	e.errs.Error(message, "cause", cause)
	return len(p), nil
}

// newConns are the connections on which no byte of a request has been read.
type newConns struct {
	conns   sync.Map // net.Conn -> nothing
	closing atomic.Bool
}

// track is for http.Server.ConnState. It takes no lock for a connection that
// has left the state.
func (n *newConns) track(c net.Conn, state http.ConnState) {
	if state != http.StateNew {
		n.conns.Delete(c)
		return
	}
	n.conns.Store(c, struct{}{})
	if n.closing.Load() {
		_ = c.Close()
	}
}

// close closes them, and those accepted from now on.
func (n *newConns) close() {
	n.closing.Store(true)
	n.conns.Range(func(c, _ any) bool {
		if conn, ok := c.(net.Conn); ok {
			_ = conn.Close() // the server notices and forgets it
		}
		return true
	})
}

// serve answers on listener until ctx is canceled, then stops: it takes requests
// for pause more, closing their connections, lets those in work finish and after
// grace cuts them, which is an error.
func serve(ctx context.Context, logger *slog.Logger, server *http.Server, listener net.Listener,
	drain func(), pause, grace time.Duration,
) error {
	var unused newConns
	server.ConnState = unused.track
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	select {
	case err := <-served:
		return errors.Join(fmt.Errorf("http server: %w", err), server.Close())
	case <-ctx.Done():
	}
	drain()
	logger.Info("draining")
	wait := time.NewTimer(pause)
	defer wait.Stop()
	var failed error
	select {
	case <-wait.C:
	case err := <-served:
		failed = fmt.Errorf("http server: %w", err)
		served = nil
	}

	// Shutdown waits up to 5 s for a connection that has sent nothing yet, and
	// that must not pass for a request that was cut.
	unused.close()

	// ctx is canceled: the shutdown needs a context of its own.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), grace)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			err = errCut
		}
		failed = errors.Join(failed, fmt.Errorf("stop the http server: %w", err), server.Close())
	}
	if served != nil {
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			failed = errors.Join(failed, fmt.Errorf("http server: %w", err))
		}
	}
	return failed
}
