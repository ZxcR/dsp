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

	"dsp-lab/platform/config"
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
		done <- serve(ctx, slog.New(slog.DiscardHandler), server, listener, 50*time.Millisecond)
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
