package publish_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/service"
)

type logs struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// The program with its settings publishes, sends heartbeats and writes a
// snapshot, and stops cleanly.
func TestProgramPublishesAndWritesSnapshots(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	c := s.live(s.campaign(s.advertiser()))
	f := newFiles(t)
	out := &logs{}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- obs.RunWith(ctx, "control", []string{
			"DSP_CONFIG_DIR=../../../../configs", "DSP_PROFILE=laptop",
			"DSP_CONTROL_HTTP_ADDR=127.0.0.1:0", "DSP_CONTROL_ADMIN_ADDR=127.0.0.1:0",
			"DSP_FILES_DIR=" + f.dir, "DSP_KAFKA_BROKERS=" + brokers, "DSP_SNAPSHOT_HEARTBEAT_MS=200",
			"DSP_POSTGRES_ADDR=" + s.cfg.Addr, "DSP_POSTGRES_USER=" + s.cfg.User,
			"DSP_POSTGRES_DATABASE=" + s.cfg.Database, "DSP_POSTGRES_PASSWORD=" + dbPassword,
		}, out, service.Work(time.Now))
	}()
	defer stop()
	wait(t, "message", func() bool { return log.has(c.ID, uint64(c.Version)) })
	wait(t, "heartbeat", func() bool { return len(log.heartbeats()) > 0 })
	wait(t, "snapshot", func() bool { return len(list(t, f.dir)) == 2 })
	if got := load(t, f.dir); byID(got)[uint32(c.ID)] == nil {
		t.Errorf("snapshot %v", got)
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the program did not stop")
	}
	if strings.Contains(out.String(), dbPassword) {
		t.Error("a secret in the log")
	}
}
