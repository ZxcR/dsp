package api_test

// One PostgreSQL server for the package, a fresh database for each test. The
// container ends itself even if the test process is killed.

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

const (
	// The image of deploy/compose.
	image      = "postgres:16.16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93"
	dbPassword = "test-password-9Q"
)

var (
	serverAddr   string
	containerErr error
	databases    atomic.Int64
)

func TestMain(m *testing.M) {
	flag.Parse()
	remove := func() {}
	if !testing.Short() {
		serverAddr, remove, containerErr = startPostgres()
	}
	code := m.Run()
	remove()
	if code == 0 {
		if err := goleak.Find(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

func startPostgres() (addr string, remove func(), err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	name := "dsp-lab-test-control-" + strings.ToLower(rand.Text()[:8])
	docker := func(args ...string) (string, error) {
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("docker %s: %w: %s", args[0], err, out)
		}
		return strings.TrimSpace(string(out)), nil
	}
	remove = func() {
		out, err := exec.Command("docker", "rm", "-f", "-v", name).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			fmt.Fprintf(os.Stderr, "remove %s: %v: %s\n", name, err, out)
		}
	}
	if _, err := docker("run", "-d", "--rm", "--init", "--name", name, "--memory", "256m",
		"-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD="+dbPassword,
		"--entrypoint", "timeout", image, "-s", "KILL", "300",
		"docker-entrypoint.sh", "postgres", "-c", "fsync=off"); err != nil {
		return "", remove, err
	}
	// The first server of the image only initializes the data and listens on a
	// socket; the second one listens on TCP.
	for {
		if _, err := docker("exec", name, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres"); err == nil {
			break
		}
		wait := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			return "", remove, errors.New("PostgreSQL did not start")
		case <-wait.C:
		}
	}
	out, err := docker("port", name, "5432/tcp")
	if err != nil {
		return "", remove, err
	}
	addr, _, _ = strings.Cut(out, "\n")
	return addr, remove, nil
}
