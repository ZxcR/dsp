package chmigrate

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"go.uber.org/goleak"
)

const (
	image         = "clickhouse/clickhouse-server:26.12-alpine@sha256:60f70857aff98cae9ea2ad17b4e9292ebbabcac8eae2f8c664fed24c8736ee15"
	containerLife = "300" // seconds: the container ends itself even if the test is killed

	adminUser, adminPassword = "admin", "admin-password"
	// labUser has the rights of the lab account of the system, minUser only what
	// migrate itself and 0001 need.
	labUser, minUser = "lab", "lab_min"
	labPassword      = "lab-password-7Q"
)

var (
	labGrants = []string{
		"GRANT ALL ON truth.* TO " + labUser,
		"GRANT SELECT ON analytics.* TO " + labUser,
		"GRANT SELECT ON system.processes TO " + labUser,
	}
	minGrants = []string{"GRANT CREATE DATABASE, CREATE TABLE, DROP TABLE, SELECT, INSERT ON truth.* TO " + minUser}
)

// One server for the whole package.
var (
	containerName string
	serverAddr    string
	containerErr  error
)

func TestMain(m *testing.M) {
	if os.Getenv(helperEnv) != "" {
		helper()
	}
	flag.Parse()
	if !testing.Short() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		containerErr = startClickHouse(ctx)
		cancel()
	}
	code := m.Run()
	if containerName != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", "-v", containerName).CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "remove %s: %v: %s\n", containerName, err, out)
			code = 1
		}
		cancel()
	}
	if code == 0 {
		if err := goleak.Find(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

func startClickHouse(ctx context.Context) error {
	name := "dsp-lab-test-clickhouse-" + strings.ToLower(rand.Text()[:8])
	containerName = name // remove it even if run fails half way
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "--init", "--name", name,
		"--memory", "1g", "-p", "127.0.0.1::9000",
		"-e", "CLICKHOUSE_USER="+adminUser, "-e", "CLICKHOUSE_PASSWORD="+adminPassword,
		"-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
		"--entrypoint", "timeout", image, "-s", "KILL", containerLife, "/entrypoint.sh",
		"--", "--logger.console=1").CombinedOutput()
	if err != nil {
		containerName = ""
		return fmt.Errorf("docker run: %w: %s", err, out)
	}
	if err := waitStarted(ctx, name); err != nil {
		return err
	}
	out, err = exec.CommandContext(ctx, "docker", "port", name, "9000/tcp").Output()
	if err != nil {
		return fmt.Errorf("docker port: %w", err)
	}
	serverAddr, _, _ = strings.Cut(strings.TrimSpace(string(out)), "\n")

	conn, err := open(adminUser, adminPassword)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	statements := []string{
		"CREATE USER " + labUser + " IDENTIFIED BY '" + labPassword + "'",
		"CREATE USER " + minUser + " IDENTIFIED BY '" + labPassword + "'",
	}
	for _, s := range append(append(statements, labGrants...), minGrants...) {
		if err := conn.Exec(ctx, s); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

// waitStarted follows the container log until the server says it is up.
func waitStarted(ctx context.Context, name string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "logs", "-f", name)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() {
		cancel()
		_ = cmd.Wait()
	}()
	var tail []string
	lines := bufio.NewScanner(out)
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		if strings.Contains(lines.Text(), "Ready for connections") {
			return nil
		}
		tail = append(tail, lines.Text())
		tail = tail[max(0, len(tail)-20):]
	}
	return errors.New("ClickHouse did not start:\n" + strings.Join(tail, "\n"))
}

func open(user, password string) (driver.Conn, error) {
	return clickhouse.Open(&clickhouse.Options{
		Addr: []string{serverAddr},
		Auth: clickhouse.Auth{Username: user, Password: password},
	})
}

// server ends the test without Docker, else it removes the database truth and
// returns an administrator connection.
func server(t *testing.T) driver.Conn {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker to start ClickHouse (use -short to skip): %v", containerErr)
	}
	conn, err := open(adminUser, adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	exec1(t, conn, "DROP DATABASE IF EXISTS truth SYNC")
	return conn
}

func exec1(t *testing.T, conn driver.Conn, query string) {
	t.Helper()
	if err := conn.Exec(context.Background(), query); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// count returns the result of a query that selects one count().
func count(t *testing.T, conn driver.Conn, query string) uint64 {
	t.Helper()
	var n uint64
	if err := conn.QueryRow(context.Background(), query).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

func labConfig() Config { return Config{Addr: serverAddr, User: labUser, Password: labPassword} }

func testLimits() limits {
	return limits{
		run:        time.Minute,
		lockWait:   30 * time.Second,
		lockPoll:   50 * time.Millisecond,
		heartbeat:  200 * time.Millisecond,
		staleAfter: 10 * time.Second,
	}
}

// messages collects the log of a run and reports chosen messages on a channel.
type messages struct {
	all   strings.Builder
	watch string
	seen  chan struct{}
}

func (m *messages) Write(p []byte) (int, error) {
	m.all.Write(p)
	if m.watch != "" && strings.Contains(string(p), m.watch) {
		close(m.seen)
		m.watch = ""
	}
	return len(p), nil
}

func newRunner(log *messages) *runner {
	return &runner{log: slog.New(slog.NewJSONHandler(log, nil)), limits: testLimits(), now: time.Now}
}
