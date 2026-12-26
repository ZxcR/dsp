package importer

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/obs"
)

type broken struct {
	grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]
	ctx context.Context
}

func (b broken) Context() context.Context     { return b.ctx }
func (broken) Recv() (*dspv1.Campaign, error) { panic("broken message") }

// The stream is read in another goroutine, and a panic there still reaches the
// one of the handler, where the server recovers it.
func TestPanicOfReadingReachesTheHandler(t *testing.T) {
	// The pool is never used: it connects only when asked for a connection.
	pool, err := pgxpool.New(t.Context(), "postgres://nobody@127.0.0.1:1/none")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	server, err := New(Options{
		Pool: pool, Currency: "RUB", Batch: 1, MaxTargetingBytes: 1, IdleTimeout: time.Minute,
		Errors: obs.NewThrottle(slog.New(slog.DiscardHandler)),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if p := recover(); p != "broken message" {
			t.Errorf("recovered %v", p)
		}
	}()
	err = server.ImportCampaigns(broken{ctx: t.Context()})
	t.Errorf("returned %v", err)
}

type gone struct {
	grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]
	ctx  context.Context
	recv <-chan struct{}
}

func (g gone) Context() context.Context { return g.ctx }
func (g gone) Recv() (*dspv1.Campaign, error) {
	<-g.recv
	return nil, context.Canceled
}

// A call that is over, as after a cut at the stop, does not wait for the idle
// time: the error of its Recv may never reach the handler.
func TestCanceledImportEnds(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://nobody@127.0.0.1:1/none")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	server, err := New(Options{
		Pool: pool, Currency: "RUB", Batch: 1, MaxTargetingBytes: 1, IdleTimeout: time.Hour,
		Errors: obs.NewThrottle(slog.New(slog.DiscardHandler)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	release := make(chan struct{})
	defer close(release)
	ended := make(chan error, 1)
	go func() { ended <- server.ImportCampaigns(gone{ctx: ctx, recv: release}) }()
	select {
	case err := <-ended:
		if status.Code(err) != codes.Canceled {
			t.Errorf("got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("the handler waits on")
	}
}
