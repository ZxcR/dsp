package obs

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

const throttleEvery = time.Second

// Throttle logs a repeating error at most once a second. Errors are told apart
// by their message, so it must be a constant text: what varies goes into args.
// It is safe for concurrent use and takes no lock for a message seen before.
type Throttle struct {
	log      *slog.Logger
	start    time.Time
	messages sync.Map // message -> *throttled
}

type throttled struct {
	next    atomic.Int64 // time since start from which the message is logged again
	skipped atomic.Int64
}

// NewThrottle returns a Throttle that writes to log.
func NewThrottle(log *slog.Logger) *Throttle {
	return &Throttle{log: log, start: time.Now()}
}

// Error logs msg and args unless msg was logged less than a second ago. The
// record says in "suppressed" how many calls were skipped since the previous one.
func (t *Throttle) Error(msg string, args ...any) {
	v, ok := t.messages.Load(msg)
	if !ok {
		v, _ = t.messages.LoadOrStore(msg, new(throttled))
	}
	m := v.(*throttled)
	now := int64(time.Since(t.start))
	next := m.next.Load()
	if now < next || !m.next.CompareAndSwap(next, now+int64(throttleEvery)) {
		m.skipped.Add(1)
		return
	}
	t.log.Error(msg, append(args[:len(args):len(args)], "suppressed", m.skipped.Swap(0))...)
}

// Flush writes, for each message with calls skipped since its last record, how
// many there were, in a record marked "at_stop". Without it the end of the last
// burst is never reported. Call it when the program stops.
func (t *Throttle) Flush() {
	t.messages.Range(func(msg, v any) bool {
		if n := v.(*throttled).skipped.Swap(0); n > 0 {
			t.log.Error(msg.(string), "suppressed", n, "at_stop", true)
		}
		return true
	})
}
