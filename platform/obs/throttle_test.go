package obs

import (
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type syncBuffer struct {
	mu   sync.Mutex
	text strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.String()
}

type record struct {
	Msg        string `json:"msg"`
	Level      string `json:"level"`
	Suppressed int    `json:"suppressed"`
}

func records(t *testing.T, log string) []record {
	t.Helper()
	var out []record
	for line := range strings.Lines(log) {
		var r record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		if r.Level != "ERROR" {
			t.Errorf("level %s", r.Level)
		}
		out = append(out, r)
	}
	return out
}

func TestThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out syncBuffer
		throttle := NewThrottle(NewLogger(&out, "tracker"))
		for range 3 {
			throttle.Error("a", "error", "x")
		}
		throttle.Error("b") // another message is not held back
		<-time.After(time.Second - time.Nanosecond)
		throttle.Error("a") // still within the second
		<-time.After(time.Nanosecond)
		throttle.Error("a")
		<-time.After(10 * time.Second)
		throttle.Error("a")

		want := []record{{"a", "ERROR", 0}, {"b", "ERROR", 0}, {"a", "ERROR", 3}, {"a", "ERROR", 0}}
		if got := records(t, out.String()); !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})
}

// A call skipped while another one is being logged may be counted by that record
// or by the next, so only the totals are fixed.
func TestThrottleConcurrentCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out syncBuffer
		throttle := NewThrottle(NewLogger(&out, "tracker"))
		for i, n := range []int{100, 50, 1} {
			var calls sync.WaitGroup
			for range n {
				calls.Go(func() { throttle.Error("a") })
			}
			calls.Wait()
			if got := len(records(t, out.String())); got != i+1 {
				t.Fatalf("%d records after second %d", got, i+1)
			}
			<-time.After(time.Second)
		}
		total := 0
		for _, r := range records(t, out.String()) {
			total += 1 + r.Suppressed
		}
		if total != 151 {
			t.Errorf("the log accounts for %d calls of 151", total)
		}
	})
}

func TestThrottleFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out syncBuffer
		throttle := NewThrottle(NewLogger(&out, "tracker"))
		throttle.Flush() // nothing logged yet
		throttle.Error("a")
		throttle.Flush() // nothing skipped
		throttle.Error("a")
		throttle.Error("a")
		throttle.Flush()
		throttle.Flush() // already written
		<-time.After(time.Second)
		throttle.Error("a")

		want := []record{{"a", "ERROR", 0}, {"a", "ERROR", 2}, {"a", "ERROR", 0}}
		if got := records(t, out.String()); !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})
}
