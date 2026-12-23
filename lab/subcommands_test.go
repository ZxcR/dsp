package main

import (
	"errors"
	"io"
	"net"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

const secret = "hunter2hunter2"

func TestMigrateSettings(t *testing.T) {
	for _, tc := range []struct {
		name    string
		environ []string
		want    string
	}{
		{"nothing", nil, "DSP_LAB_CLICKHOUSE_ADDR, DSP_LAB_CLICKHOUSE_USER, DSP_LAB_CLICKHOUSE_PASSWORD"},
		{"no address", []string{"DSP_LAB_CLICKHOUSE_USER=lab", "DSP_LAB_CLICKHOUSE_PASSWORD=" + secret}, "DSP_LAB_CLICKHOUSE_ADDR"},
		{"typo", []string{"DSP_LAB_CLICKHOUSE_PASWORD=" + secret}, "unknown settings: DSP_LAB_CLICKHOUSE_PASWORD"},
		{"nobody listens", []string{
			"DSP_LAB_CLICKHOUSE_ADDR=127.0.0.1:1",
			"DSP_LAB_CLICKHOUSE_USER=lab", "DSP_LAB_CLICKHOUSE_PASSWORD=" + secret,
		}, "create database truth"},
	} {
		var logs strings.Builder
		if code := run(t.Context(), []string{"migrate"}, tc.environ, &logs, io.Discard); code != exitError {
			t.Errorf("%s: code %d", tc.name, code)
		}
		if !strings.Contains(logs.String(), tc.want) || strings.Contains(logs.String(), secret) {
			t.Errorf("%s: log %s", tc.name, logs.String())
		}
	}
}

// The server needs none of the ClickHouse settings and accepts all of them.
func TestClickHouseSettingsAreKnown(t *testing.T) {
	if err := checkEnv([]string{
		"DSP_LAB_CLICKHOUSE_ADDR=a", "DSP_LAB_CLICKHOUSE_USER=b", "DSP_LAB_CLICKHOUSE_PASSWORD=c",
	}); err != nil {
		t.Error(err)
	}
}

// A signal ends a migration that waits for a server that never answers.
func TestSignalStopsMigrate(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	cmd := program(t, []string{
		"DSP_LAB_CLICKHOUSE_ADDR=" + listener.Addr().String(),
		"DSP_LAB_CLICKHOUSE_USER=lab", "DSP_LAB_CLICKHOUSE_PASSWORD=" + secret,
	}, "migrate")
	var out strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	// The handshake has begun, so the signal handler is installed.
	if _, err := conn.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	// The driver alone would give up after 30 seconds.
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()
	select {
	case err = <-ended:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		err = <-ended
		t.Log(err)
		t.Fatal("the signal did not stop the program")
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != exitError {
		t.Fatalf("exit: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "context canceled") || strings.Contains(out.String(), secret) {
		t.Errorf("log: %s", out.String())
	}
}

func TestHealthcheck(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	var stderr strings.Builder
	cmd := program(t, []string{"DSP_LAB_ADMIN_ADDR=" + addr}, "healthcheck")
	cmd.Stderr = &stderr
	var exit *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != exitError {
		t.Fatalf("nobody listens: %v", err)
	}
	if !strings.Contains(stderr.String(), "unhealthy") {
		t.Errorf("stderr: %q", stderr.String())
	}

	server := program(t, []string{"DSP_LAB_ADMIN_ADDR=" + addr})
	out, err := server.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := out.Read(make([]byte, 1)); err != nil { // "started"
		t.Fatal(err)
	}
	if err := program(t, []string{"DSP_LAB_ADMIN_ADDR=" + addr}, "healthcheck").Run(); err != nil {
		t.Errorf("running server: %v", err)
	}
	if err := server.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, out)
	if err := server.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestExtraArgumentFails(t *testing.T) {
	for _, args := range [][]string{{"migrate", "now"}, {"healthcheck", "-v"}} {
		var stderr strings.Builder
		if code := run(t.Context(), args, nil, io.Discard, &stderr); code != exitUsage ||
			!strings.Contains(stderr.String(), args[1]) {
			t.Errorf("%q: %d %q", args, code, stderr.String())
		}
	}
}
