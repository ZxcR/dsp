package exchange

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Status tells the p99 of the last 10 seconds, warm-up excluded, and that it is
// above every answer when the bidder has stopped answering.
func TestRecentP99(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The time of synctest stands while the run is prepared.
		first := time.Now()
		b := &bidder{do: func(*asked, int, time.Duration) behaviour {
			switch since := time.Since(first); {
			case since < 2*time.Second: // the warm-up is slow
				return behaviour{delay: 90 * time.Millisecond}
			case since < 16*time.Second:
				return behaviour{delay: 20 * time.Millisecond}
			case since < 27*time.Second:
				return behaviour{delay: time.Millisecond}
			}
			return behaviour{hang: true}
		}}
		m := NewManager(t.Context(), config(files(t), b, &table{}))
		defer m.Close()
		if err := m.Start(steady("duration=40s")); err != nil {
			t.Fatal(err)
		}
		at := func(d time.Duration) int64 {
			<-time.After(time.Until(first.Add(d)))
			synctest.Wait()
			return m.Status().RecentP99Us
		}
		if got := at(3 * time.Second); got != 0 {
			t.Error("the warm-up counts", got)
		}
		if got := at(10 * time.Second); got < 20_000 || got > 20_200 {
			t.Error("20 ms", got)
		}
		if got := at(27 * time.Second); got < 1000 || got > 1100 {
			t.Error("the slow seconds are older than the window", got)
		}
		if got := at(31 * time.Second); got != -1 {
			t.Error("a silent bidder", got)
		}
		if err := m.Stop(); err != nil {
			t.Fatal(err)
		}
		if err := m.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := m.Status().RecentP99Us; got != 0 {
			t.Error("after the run", got)
		}
	})
}

// The label of the profiles is told when a run begins and when it is over.
func TestOnRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var told []string
		cfg := config(files(t), &bidder{}, &table{})
		cfg.OnRun = func(id string) {
			mu.Lock()
			defer mu.Unlock()
			told = append(told, id)
		}
		m := NewManager(t.Context(), cfg)
		defer m.Close()
		for _, id := range []string{"", "eight"} {
			req := steady("duration=10s")
			req.RunID = id
			finish(t, m, req)
		}
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if len(told) != 4 || told[0] == "" || told[1] != "" || told[2] != "eight" || told[3] != "" {
			t.Errorf("%q", told)
		}
	})
}
