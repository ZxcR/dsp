package admission

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dsp-lab/services/bidder/internal/openrtb"
)

var start = time.Date(2030, 1, 2, 12, 0, 0, 0, time.UTC)

func freshGate(maxInflight int) *Gate {
	f := NewFreshness(start, time.Minute)
	f.Confirm(start)
	return NewGate(f, maxInflight, 5*time.Millisecond)
}

// Every condition broken together, then repaired one by one: the reason is that
// of the first broken one, in the order of TZ 6.1.
func TestAdmitOrder(t *testing.T) {
	stale := NewFreshness(start, time.Minute)
	g := NewGate(stale, 0, 5*time.Millisecond)
	ex := &Exchange{Limit: NewLimiter(start, 1)}
	ex.Limit.Allow(start) // the rate is spent
	g.Kill.Store(true)
	const late = 6 * time.Millisecond

	steps := []struct {
		want   openrtb.Reason
		repair func()
	}{
		{KillSwitch, func() { g.Kill.Store(false) }},
		{ExchangeOff, func() { ex.Enabled = true }},
		{StaleSnapshot, func() { stale.Confirm(start) }},
		{Shed, func() { g.maxInflight = 1 }}, // too many in work
	}
	for _, s := range steps {
		if got := g.Admit(ex, late, start); got != s.want {
			t.Fatalf("got %q, want %q", got, s.want)
		}
		s.repair()
	}
	if got := g.Admit(ex, late, start); got != Shed {
		t.Fatal("waited too long:", got)
	}
	if got := g.Admit(ex, 0, start); got != Shed {
		t.Fatal("over the rate:", got)
	}
	ex.Limit = nil
	if got := g.Admit(nil, 0, start); got != ExchangeOff {
		t.Fatal("unknown exchange:", got)
	}
	if got := g.Admit(ex, 5*time.Millisecond, start); got != "" || g.Inflight() != 1 {
		t.Fatal("at the limit of the wait it is taken:", got, g.Inflight())
	}
	if got := g.Admit(ex, 0, start); got != Shed || g.Inflight() != 1 {
		t.Fatal("second in work:", got, g.Inflight())
	}
	g.Done()
	if g.Inflight() != 0 {
		t.Fatal(g.Inflight())
	}
}

func TestShedByQueueDoesNotSpendTheRate(t *testing.T) {
	g := freshGate(10)
	ex := &Exchange{Enabled: true, Limit: NewLimiter(start, 1)}
	if got := g.Admit(ex, time.Second, start); got != Shed || g.Inflight() != 0 {
		t.Fatal(got, g.Inflight())
	}
	if got := g.Admit(ex, 0, start); got != "" {
		t.Fatal(got)
	}
}

func TestInflightUnderConcurrency(t *testing.T) {
	g := freshGate(8)
	ex := &Exchange{Enabled: true}
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if g.Admit(ex, 0, start) == "" {
				admitted.Add(1)
			}
		})
	}
	wg.Wait()
	if admitted.Load() != 8 || g.Inflight() != 8 {
		t.Fatal(admitted.Load(), g.Inflight())
	}
}

func TestFreshness(t *testing.T) {
	f := NewFreshness(start, 300*time.Second)
	if f.Fresh(start) || f.Age(start.Add(time.Second)) != time.Second {
		t.Fatal("without a snapshot")
	}
	f.Confirm(start.Add(10 * time.Second))
	edge := start.Add(310 * time.Second)
	if !f.Fresh(edge) || f.Fresh(edge.Add(time.Nanosecond)) || f.Age(edge) != 300*time.Second {
		t.Fatal("max_age", f.Age(edge))
	}
	f.Confirm(edge.Add(time.Hour))
	if !f.Fresh(edge.Add(time.Hour)) {
		t.Fatal("confirmed again")
	}
}

func TestLimiter(t *testing.T) {
	for _, qps := range []int{0, -1, int(time.Second) + 1} {
		if l := NewLimiter(start, qps); l != nil || !l.Allow(start) {
			t.Fatal("no limit for", qps)
		}
	}
	count := func(l *Limiter, at time.Time, n int) (allowed int) {
		for range n {
			if l.Allow(at) {
				allowed++
			}
		}
		return allowed
	}
	l := NewLimiter(start, 100) // a burst of 10
	if n := count(l, start, 50); n != 10 {
		t.Fatal("burst", n)
	}
	if n := count(l, start.Add(9*time.Millisecond), 5); n != 0 {
		t.Fatal("before the next one is due", n)
	}
	if n := count(l, start.Add(10*time.Millisecond), 5); n != 1 {
		t.Fatal("one per 10 ms", n)
	}
	// A long pause gives one burst and no more.
	if n := count(l, start.Add(time.Hour), 50); n != 10 {
		t.Fatal("after a pause", n)
	}
	// Under an even flow above the rate the rate passes.
	l = NewLimiter(start, 100)
	passed := 0
	for i := range 10_000 { // 10 s at 1000 per second
		if l.Allow(start.Add(time.Duration(i) * time.Millisecond)) {
			passed++
		}
	}
	if passed < 1000 || passed > 1010 {
		t.Fatal("rate", passed)
	}
	if n := count(NewLimiter(start, 1), start, 3); n != 1 {
		t.Fatal("a slow rate has a burst of one", n)
	}
}
