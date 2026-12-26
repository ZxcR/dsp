package publish_test

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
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
			"DSP_CONTROL_HTTP_ADDR=127.0.0.1:0", "DSP_CONTROL_GRPC_ADDR=127.0.0.1:0",
			"DSP_CONTROL_ADMIN_ADDR=127.0.0.1:0", "DSP_CONTROL_ADMIN_KEY=" + adminKey,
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
	// ControlAdmin of the program takes an import of the administrator.
	wait(t, "the key", func() bool { return strings.Contains(out.String(), "the key of the administrator is in force") })
	var address string
	wait(t, "the address of imports", func() bool {
		for line := range strings.Lines(out.String()) {
			var v map[string]any
			if json.Unmarshal([]byte(line), &v) == nil && v["msg"] == "listening for imports" {
				address, _ = v["grpc_addr"].(string)
			}
		}
		return address != ""
	})
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			return streamer(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+adminKey), desc, cc, method, opts...)
		}))
	if err != nil {
		t.Fatal(err)
	}
	got, err := send(t, dspv1.NewControlAdminClient(conn), imported(900, 90))
	if err != nil || got.Imported != 1 {
		t.Fatal(got, err)
	}
	wait(t, "the imported campaign", func() bool { return log.has(900, 1) })
	if err := conn.Close(); err != nil {
		t.Fatal(err)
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

// SIGTERM with an import and a slow upload in work: both are cut after one
// drain_s, not one after the other, and the committed batch of the import
// stays. It takes the 11 s of the drain.
func TestProgramStopsImportsAndRequestsAtOnce(t *testing.T) {
	// The least the program takes, and the most it takes after that (decision
	// 019, 17): a connection to the admin port that comes at the end and sends
	// nothing holds it for 5 s. One server after the other would take 2 * drain.
	const drain, rest = 11 * time.Second, 9 * time.Second
	s := newStand(t)
	f := newFiles(t)
	out := &logs{}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- obs.RunWith(ctx, "control", []string{
			"DSP_CONFIG_DIR=../../../../configs", "DSP_PROFILE=laptop",
			"DSP_CONTROL_HTTP_ADDR=127.0.0.1:0", "DSP_CONTROL_GRPC_ADDR=127.0.0.1:0",
			"DSP_CONTROL_ADMIN_ADDR=127.0.0.1:0", "DSP_CONTROL_DRAIN_S=11", "DSP_CONTROL_IMPORT_BATCH=2",
			"DSP_CONTROL_ADMIN_KEY=" + adminKey, "DSP_FILES_DIR=" + f.dir, "DSP_KAFKA_BROKERS=" + brokers,
			"DSP_POSTGRES_ADDR=" + s.cfg.Addr, "DSP_POSTGRES_USER=" + s.cfg.User,
			"DSP_POSTGRES_DATABASE=" + s.cfg.Database, "DSP_POSTGRES_PASSWORD=" + dbPassword,
		}, out, service.Work(time.Now))
	}()
	defer stop()
	logged := func(message, field string) (value string) {
		wait(t, message, func() bool {
			for line := range strings.Lines(out.String()) {
				var v map[string]any
				if json.Unmarshal([]byte(line), &v) == nil && v["msg"] == message {
					value, _ = v[field].(string)
					return true
				}
			}
			return false
		})
		return value
	}
	conn, err := grpc.NewClient(logged("listening for imports", "grpc_addr"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	// Until the key is in force every import is told to come later.
	logged("the key of the administrator is in force", "msg")
	client := dspv1.NewControlAdminClient(conn)
	refused, err := client.ImportCampaigns(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := refused.RecvMsg(&dspv1.ImportSummary{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("an import without a key: %v", err)
	}
	stream, err := client.ImportCampaigns(metadata.AppendToOutgoingContext(t.Context(),
		"authorization", "Bearer "+adminKey))
	if err != nil {
		t.Fatal(err)
	}
	for id := range uint32(3) { // one batch of two, one campaign waiting for the next
		if err := stream.Send(imported(id+1, 1)); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, "the first batch", func() bool { return s.count("SELECT count(*) FROM campaign") == 2 })

	// An upload that keeps coming, so that only the end of the drain stops it.
	body, writer := io.Pipe()
	req, err := http.NewRequestWithContext(t.Context(), "POST",
		"http://"+logged("listening", "http_addr")+"/v1/segments/upload", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminKey)
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	var wg sync.WaitGroup
	wg.Go(func() {
		res, err := (&http.Client{Transport: transport}).Do(req)
		if err == nil {
			_ = res.Body.Close()
		}
		_ = body.Close()
	})
	wg.Go(func() {
		for {
			if _, err := io.WriteString(writer, strings.Repeat("a", 32)+",1\n"); err != nil {
				return
			}
			sleep(500 * time.Millisecond)
		}
	})
	defer wg.Wait()
	defer func() { _ = body.Close() }()
	wait(t, "the upload in work", func() bool {
		entries, _ := os.ReadDir(f.dir + "/uploads/segments")
		return len(entries) == 1
	})

	begin := time.Now()
	stop()
	select {
	case err := <-done:
		if took := time.Since(begin); took < drain || took > drain+rest {
			t.Errorf("the stop took %v of %v\n%s", took, drain, out.String())
		}
		if err == nil || !strings.Contains(err.Error(), "grpc") || !strings.Contains(err.Error(), "http") {
			t.Errorf("got %v", err)
		}
	case <-time.After(3 * drain):
		t.Fatal("the program did not stop")
	}
	if _, err := stream.CloseAndRecv(); err == nil {
		t.Error("the import was answered")
	}
	if n := s.count("SELECT count(*) FROM campaign"); n != 2 {
		t.Errorf("%d campaigns, want the two of the committed batch", n)
	}
}
