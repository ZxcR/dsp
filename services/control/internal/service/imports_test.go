package service

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/importer"
)

// serving starts server as the program does and returns a client of it.
func serving(t *testing.T, server dspv1.ControlAdminServer, errs *obs.Throttle) dspv1.ControlAdminClient {
	t.Helper()
	listener := listen(t)
	imported := startImports(server, listener, open, errs, measured())
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		imported.grpc.Stop()
		if err := <-imported.served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	return dspv1.NewControlAdminClient(conn)
}

// A client that stops sending does not keep its handler: the import ends. The
// time is counted from the last campaign, not from the start of the stream.
func TestSilentImportEnds(t *testing.T) {
	// No batch is full and no stream of the first kind ends well, so nothing
	// reaches the database: the address answers nobody.
	pool, err := pgxpool.New(t.Context(), "postgres://nobody@127.0.0.1:1/none")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	const idle = time.Second
	server, err := importer.New(importer.Options{
		Pool: pool, ExchangeIDs: []uint32{1}, Currency: "RUB", Batch: 100, MaxTargetingBytes: 65536,
		IdleTimeout: idle, Errors: discarded(),
	})
	if err != nil {
		t.Fatal(err)
	}
	client := serving(t, server, discarded())
	campaign := func(id uint32) *dspv1.Campaign {
		return &dspv1.Campaign{
			Id: id, AdvertiserId: 1, Timezone: "UTC", Goal: dspv1.Goal_GOAL_CPM,
			GoalPriceMicros: 1000, MaxBidMicros: 1000, DailyBudgetMicros: 1_000_000, StartsMs: 1,
		}
	}

	t.Run("silent", func(t *testing.T) {
		stream, err := client.ImportCampaigns(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(campaign(1)); err != nil {
			t.Fatal(err)
		}
		ended := make(chan error, 1)
		go func() { ended <- stream.RecvMsg(&dspv1.ImportSummary{}) }()
		select {
		case err := <-ended:
			if status.Code(err) != codes.DeadlineExceeded {
				t.Errorf("got %v", err)
			}
		case <-time.After(10 * idle):
			t.Error("the import goes on")
		}
	})
	t.Run("slow", func(t *testing.T) {
		stream, err := client.ImportCampaigns(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		// Twice the idle time in all, a fifth of it between two campaigns.
		for id := range uint32(10) {
			<-time.After(idle / 5)
			if err := stream.Send(campaign(id + 1)); err != nil {
				t.Fatal(err)
			}
		}
		// All were taken: only the database, which is not there, refuses.
		if _, err := stream.CloseAndRecv(); status.Code(err) != codes.Unavailable {
			t.Errorf("got %v", err)
		}
	})
}

type panicking struct {
	dspv1.UnimplementedControlAdminServer
}

func (panicking) ImportCampaigns(grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]) error {
	panic("secret of the client")
}

// A panic of a handler fails its call only, and the log does not quote it.
func TestPanicOfAnImport(t *testing.T) {
	var logged bytes.Buffer
	client := serving(t, panicking{}, obs.NewThrottle(slog.New(slog.NewJSONHandler(&logged, nil))))
	for range 2 {
		stream, err := client.ImportCampaigns(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.CloseAndRecv(); status.Code(err) != codes.Internal {
			t.Fatalf("got %v", err)
		}
	}
	// The handler logs before it answers, so the log is complete by now.
	if s := logged.String(); !strings.Contains(s, "panic in the import") || !strings.Contains(s, "ImportCampaigns") ||
		strings.Contains(s, "secret of the client") {
		t.Errorf("log: %s", s)
	}
}
