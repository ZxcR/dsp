package admin

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	ready := true
	s := httptest.NewServer(handler(newRegistry(), func() bool { return ready }))
	defer s.Close()
	addr := strings.TrimPrefix(s.URL, "http://")
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []string{addr, ":" + port, "0.0.0.0:" + port} {
		if err := Check(t.Context(), a); err != nil {
			t.Errorf("%s: %v", a, err)
		}
	}
	ready = false
	if err := Check(t.Context(), addr); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("not ready: %v", err)
	}
}

func TestCheckFails(t *testing.T) {
	redirect := httptest.NewServer(http.RedirectHandler("/healthz", http.StatusFound))
	defer redirect.Close()
	// Accepts and never answers.
	silent, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = silent.Close() }()
	closed, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Close()

	for _, tc := range []struct{ name, addr, want string }{
		{"redirect", strings.TrimPrefix(redirect.URL, "http://"), "302"},
		{"silent", silent.Addr().String(), "did not answer within"},
		{"nobody", closed.Addr().String(), "cannot be reached"},
		{"no port", "hunter2", "fixed port"},
		{"port zero", "127.0.0.1:0", "fixed port"},
	} {
		if err := Check(t.Context(), tc.addr); err == nil || !strings.Contains(err.Error(), tc.want) ||
			strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestLocalTarget(t *testing.T) {
	for addr, want := range map[string]string{
		":9090":          "127.0.0.1:9090",
		"0.0.0.0:9090":   "127.0.0.1:9090",
		"[::]:9090":      "[::1]:9090",
		"127.0.0.2:9090": "127.0.0.2:9090",
		"lab:9090":       "lab:9090",
	} {
		if got, err := localTarget(addr); err != nil || got != want {
			t.Errorf("%s: %q %v", addr, got, err)
		}
	}
}
