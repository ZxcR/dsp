// Package admission decides whether the bidder takes a bid request at all,
// before its body is read (TZ 6.1, step 1). It takes no lock.
package admission

import (
	"math"
	"sync/atomic"
	"time"

	"dsp-lab/services/bidder/internal/openrtb"
)

// Reasons of a refusal, values of the closed list of TZ 6.1.
const (
	KillSwitch    openrtb.Reason = "kill_switch"
	ExchangeOff   openrtb.Reason = "exchange_off"
	StaleSnapshot openrtb.Reason = "stale_snapshot"
	Shed          openrtb.Reason = "shed"
)

// Gate admits requests. It is safe for concurrent use.
type Gate struct {
	// Kill is the kill switch of control, off by default.
	Kill atomic.Bool
	// Snapshot tells whether the campaigns are fresh.
	Snapshot *Freshness

	maxInflight int64
	queueLimit  time.Duration
	inflight    atomic.Int64
}

// NewGate takes the limit of requests in work and the longest a request may have
// waited before it is taken.
func NewGate(snapshot *Freshness, maxInflight int, queueLimit time.Duration) *Gate {
	return &Gate{Snapshot: snapshot, maxInflight: int64(maxInflight), queueLimit: queueLimit}
}

// Exchange is what admission knows about an exchange.
type Exchange struct {
	Enabled bool
	Limit   *Limiter // nil: no qps_limit
}

// Admit checks the conditions in the order of TZ 6.1. A nil exchange is an
// unknown one. An empty reason means the request is taken: it then holds a place
// among the requests in work and the caller must call Done.
func (g *Gate) Admit(ex *Exchange, waited time.Duration, now time.Time) openrtb.Reason {
	switch {
	case g.Kill.Load():
		return KillSwitch
	case ex == nil || !ex.Enabled:
		return ExchangeOff
	case !g.Snapshot.Fresh(now):
		return StaleSnapshot
	}
	for {
		n := g.inflight.Load()
		if n >= g.maxInflight {
			return Shed
		}
		if g.inflight.CompareAndSwap(n, n+1) {
			break
		}
	}
	// The rate is the last check, so that a request shed for another reason does
	// not spend it.
	if waited > g.queueLimit || !ex.Limit.Allow(now) {
		g.Done()
		return Shed
	}
	return ""
}

// Done gives back the place of an admitted request.
func (g *Gate) Done() { g.inflight.Add(-1) }

// Inflight is the number of admitted requests in work.
func (g *Gate) Inflight() int64 { return g.inflight.Load() }

// Freshness is the time since the campaigns were last confirmed: since control
// sent the oldest of the last heartbeats of the partitions of campaign.updates
// (docs/decisions/020-bidder-updates.md).
type Freshness struct {
	base   time.Time
	maxAge time.Duration
	// last is the time of the last confirmation, after base, by the monotonic
	// clock. never until the first one.
	last atomic.Int64
}

const never = math.MinInt64

// NewFreshness starts without a confirmation.
func NewFreshness(now time.Time, maxAge time.Duration) *Freshness {
	f := &Freshness{base: now, maxAge: maxAge}
	f.last.Store(never)
	return f
}

// Confirm records that the campaigns in use were current at now.
func (f *Freshness) Confirm(now time.Time) { f.last.Store(int64(now.Sub(f.base))) }

// Forget takes the confirmation back.
func (f *Freshness) Forget() { f.last.Store(never) }

// Fresh reports that there is a confirmation no older than the limit.
func (f *Freshness) Fresh(now time.Time) bool {
	last := f.last.Load()
	return last != never && now.Sub(f.base)-time.Duration(last) <= f.maxAge
}

// Age is the time since the last confirmation, or since the start without one.
func (f *Freshness) Age(now time.Time) time.Duration {
	since := now.Sub(f.base)
	if last := f.last.Load(); last != never {
		since -= time.Duration(last)
	}
	return since
}

// Limiter keeps an exchange within its qps_limit: the generic cell rate
// algorithm on one atomic number. After a pause it lets through a burst of the
// requests of burstWindow, at least one.
type Limiter struct {
	base            time.Time
	interval, slack int64 // nanoseconds between requests; how early one may come
	// next is when the next request is due at the even rate, after base.
	next atomic.Int64
}

const burstWindow = 100 * time.Millisecond

// NewLimiter returns nil, which allows everything, for a qps of 0 (and for one
// above a request per nanosecond).
func NewLimiter(now time.Time, qps int) *Limiter {
	if qps <= 0 || qps > int(time.Second) {
		return nil
	}
	interval := int64(time.Second) / int64(qps)
	burst := max(int64(burstWindow)/interval, 1)
	return &Limiter{base: now, interval: interval, slack: interval * (burst - 1)}
}

// Allow takes one request if the rate permits it at now.
func (l *Limiter) Allow(now time.Time) bool {
	if l == nil {
		return true
	}
	at := int64(now.Sub(l.base))
	for {
		next := l.next.Load()
		if next-at > l.slack {
			return false
		}
		if l.next.CompareAndSwap(next, max(next, at)+l.interval) {
			return true
		}
	}
}
