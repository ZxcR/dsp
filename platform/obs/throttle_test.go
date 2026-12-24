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

// records gives "msg suppressed" for each line of the log.
func records(t *testing.T, log string) []string {
	t.Helper()
	var out []string
	for line := range strings.Lines(log) {
		var r struct {
			Msg        string      `json:"msg"`
			Level      string      `json:"level"`
			Suppressed json.Number `json:"suppressed"`
		}
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		if r.Level != "ERROR" {
			t.Errorf("level %s", r.Level)
		}
		out = append(out, r.Msg+" "+r.Suppressed.String())
	}
	return out
}

func TestThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out syncBuffer
		throttle := NewThrottle(NewLogger(&out, "tracker"))
		burst := func(msg string, n int) {
			var calls sync.WaitGroup
			for range n {
				calls.Go(func() { throttle.Error(msg, "error", "x") })
			}
			calls.Wait()
		}
		burst("a", 100) // one record, 99 skipped
		burst("b", 1)   // another message is not held back
		<-time.After(time.Second - time.Nanosecond)
		burst("a", 1) // still within the second
		<-time.After(time.Nanosecond)
		burst("a", 50) // one record with the 100 skipped, 49 skipped
		<-time.After(10 * time.Second)
		burst("a", 1)
		<-time.After(time.Second)
		burst("a", 1)

		want := []string{"a 0", "b 0", "a 100", "a 49", "a 0"}
		if got := records(t, out.String()); !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}
