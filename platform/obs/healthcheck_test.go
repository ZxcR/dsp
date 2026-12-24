package obs

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dsp-lab/platform/config"
)

func TestHealthcheckCommand(t *testing.T) {
	ready := true
	server := httptest.NewServer(NewAdminHandler(NewRegistry("tracker"), func() bool { return ready }))
	defer server.Close()
	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	run := func(addr string) (int, string) {
		var out, errOut strings.Builder
		env := []string{"DSP_CONFIG_DIR=../../configs", "DSP_TRACKER_ADMIN_ADDR=" + addr}
		code := execute(t.Context(), "tracker", nil, []string{"healthcheck"}, env, &out, &errOut)
		if out.Len() != 0 {
			t.Errorf("stdout: %s", out.String())
		}
		return code, errOut.String()
	}

	// A wildcard listen address is called on the loopback address.
	for _, addr := range []string{"127.0.0.1:" + port, ":" + port, "0.0.0.0:" + port} {
		if code, errText := run(addr); code != 0 || errText != "" {
			t.Errorf("%s: code %d, %q", addr, code, errText)
		}
	}
	ready = false
	if code, errText := run(":" + port); code != 1 || !strings.Contains(errText, "/readyz answered 503") {
		t.Errorf("not ready: code %d, %q", code, errText)
	}
	server.Close()
	if code, errText := run(":" + port); code != 1 || !strings.Contains(errText, "cannot be reached") {
		t.Errorf("no server: code %d, %q", code, errText)
	}
	for _, addr := range []string{"nonsense", ":0"} {
		if code, errText := run(addr); code != 1 || !strings.Contains(errText, "admin_addr") {
			t.Errorf("%s: code %d, %q", addr, code, errText)
		}
	}
}

// A redirect or another answer is not readiness.
func TestHealthcheckDoesNotFollowRedirects(t *testing.T) {
	server := httptest.NewServer(http.RedirectHandler("/healthz", http.StatusFound))
	defer server.Close()
	if err := check(t.Context(), server.Listener.Addr().String()); err == nil || !strings.Contains(err.Error(), "302") {
		t.Errorf("got %v", err)
	}
}

func TestMigrateCommand(t *testing.T) {
	env := testEnv()
	called := 0
	var result error
	migrate := func(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
		called++
		if cfg.Postgres.User != "control" || cfg.Secrets.PostgresPassword.Reveal() != "pw-123" {
			t.Errorf("settings: %+v", cfg.Postgres)
		}
		log.Info("migrating")
		return result
	}
	env = append(env, "DSP_POSTGRES_USER=control", "DSP_POSTGRES_PASSWORD=pw-123")
	run := func(args []string, env []string, m ...Migrate) (int, string) {
		var out, errOut strings.Builder
		code := execute(t.Context(), "tracker", nil, args, env, &out, &errOut, m...)
		return code, out.String() + errOut.String()
	}

	if code, out := run([]string{"migrate"}, env, migrate); code != 0 || !strings.Contains(out, "migrating") {
		t.Errorf("code %d, %s", code, out)
	}
	result = context.DeadlineExceeded
	if code, out := run([]string{"migrate"}, env, migrate); code != 1 || !strings.Contains(out, "deadline exceeded") {
		t.Errorf("failed migrate: code %d, %s", code, out)
	}
	if code, out := run([]string{"migrate"}, append(env, "DSP_NOPE=1"), migrate); code != 1 || !strings.Contains(out, "DSP_NOPE") {
		t.Errorf("bad settings: code %d, %s", code, out)
	}
	if called != 2 {
		t.Errorf("migrate ran %d times", called)
	}

	for _, args := range [][]string{{"migrate"}, {"serve"}, {"healthcheck", "x"}} {
		if code, out := run(args, env); code != 2 || !strings.Contains(out, "want nothing or healthcheck") {
			t.Errorf("%v: code %d, %s", args, code, out)
		}
	}
	if code, out := run([]string{"drop"}, env, migrate); code != 2 || !strings.Contains(out, "healthcheck or migrate") {
		t.Errorf("code %d, %s", code, out)
	}
}
