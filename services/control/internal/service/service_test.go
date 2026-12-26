package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/platform/obs/grpcobs"
)

func TestCheck(t *testing.T) {
	cfg, err := config.Load([]string{"DSP_CONFIG_DIR=../../../../configs"})
	if err != nil {
		t.Fatal(err)
	}
	if err := check(cfg); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*config.Config){
		"address": func(c *config.Config) { c.Control.HTTPAddr = "" },
		"grpc":    func(c *config.Config) { c.Control.GRPCAddr = "" },
		"body":    func(c *config.Config) { c.Control.MaxBodyBytes = 0 },
		"upload":  func(c *config.Config) { c.Control.MaxUploadBytes = 0 },
		"page":    func(c *config.Config) { c.Control.PageSize = 0 },
		"batch":   func(c *config.Config) { c.Control.ImportBatch = 0 },
		"drain":   func(c *config.Config) { c.Control.DrainS = 0 },
		// As long as a silent client may hold a request: the stop would fail.
		"short drain": func(c *config.Config) { c.Control.DrainS = 10 },
		"full":        func(c *config.Config) { c.Snapshot.FullIntervalS = 0 },
		"heartbeat":   func(c *config.Config) { c.Snapshot.HeartbeatMS = 0 },
		"short key":   func(c *config.Config) { c.Secrets.ControlAdminKey = "short-secret" },
	} {
		c := *cfg
		change(&c)
		if err := check(&c); err == nil || strings.Contains(err.Error(), "short-secret") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A request that does not finish in the time of the stop is cut, and the stop
// reports it.
func TestServeCutsWhatIsTooSlow(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	server := newServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}), nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, slog.New(slog.DiscardHandler), server, listener, idleImports(t), 50*time.Millisecond)
	}()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	answered := make(chan error, 1)
	go func() {
		res, err := (&http.Client{Transport: transport}).Get("http://" + listener.Addr().String())
		if err == nil {
			_, _ = io.Copy(io.Discard, res.Body)
			_ = res.Body.Close()
		}
		answered <- err
	}()
	<-started
	cancel()
	if err := <-done; !errors.Is(err, errCut) {
		t.Errorf("got %v", err)
	}
	if err := <-answered; err == nil {
		t.Error("the request was answered")
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// open lets every call in: for the tests that are not about the keys.
func open(context.Context) error { return nil }

func discarded() *obs.Throttle { return obs.NewThrottle(slog.New(slog.DiscardHandler)) }

// measured is for the tests that are not about the metrics of gRPC.
func measured() *grpcobs.Server {
	s, err := grpcobs.NewServer(prometheus.NewRegistry())
	if err != nil {
		panic(err) // a registry of its own cannot refuse
	}
	return s
}

func idleImports(t *testing.T) *imports {
	return startImports(dspv1.UnimplementedControlAdminServer{}, listen(t), open, discarded(), measured())
}

// endless is an import that takes messages until it is cut.
type endless struct {
	dspv1.UnimplementedControlAdminServer
	took chan struct{}
}

func (e endless) ImportCampaigns(s grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]) error {
	if _, err := s.Recv(); err != nil {
		return err
	}
	close(e.took)
	_, err := s.Recv()
	return err
}

// An import in work and a slow request share the time of the stop: it does not
// take one after the other.
func TestStopOfBothServersAtOnce(t *testing.T) {
	const grace = 2 * time.Second
	listener, importListener := listen(t), listen(t)
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	server := newServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}), nil)
	admin := endless{took: make(chan struct{})}
	imported := startImports(admin, importListener, open, discarded(), measured())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, slog.New(slog.DiscardHandler), server, listener, imported, grace)
	}()

	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	answered := make(chan error, 1)
	go func() {
		res, err := (&http.Client{Transport: transport}).Get("http://" + listener.Addr().String())
		if err == nil {
			_ = res.Body.Close()
		}
		answered <- err
	}()
	conn, err := grpc.NewClient(importListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	stream, err := dspv1.NewControlAdminClient(conn).ImportCampaigns(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&dspv1.Campaign{Id: 1}); err != nil {
		t.Fatal(err)
	}
	<-started
	<-admin.took

	begin := time.Now()
	cancel()
	err = <-done
	if took := time.Since(begin); took < grace || took > grace*3/2 {
		t.Errorf("the stop took %v of %v", took, grace)
	}
	if !errors.Is(err, errCut) || !strings.Contains(err.Error(), "http") || !strings.Contains(err.Error(), "grpc") {
		t.Errorf("got %v", err)
	}
	if _, err := stream.CloseAndRecv(); err == nil {
		t.Error("the import was answered")
	}
	if err := <-answered; err == nil {
		t.Error("the request was answered")
	}
}

// A server of imports that fails ends the program, as the one of the API does.
func TestServeEndsWhenTheGRPCServerFails(t *testing.T) {
	listener, importListener := listen(t), listen(t)
	server := newServer(http.NotFoundHandler(), nil)
	imported := startImports(dspv1.UnimplementedControlAdminServer{}, importListener, open, discarded(), measured())
	done := make(chan error, 1)
	go func() {
		done <- serve(t.Context(), slog.New(slog.DiscardHandler), server, listener, imported, time.Second)
	}()
	if err := importListener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil || !strings.HasPrefix(err.Error(), "grpc server: ") {
			t.Errorf("got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the program goes on")
	}
	if _, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String()); err == nil {
		t.Error("the API still listens")
	}
}
