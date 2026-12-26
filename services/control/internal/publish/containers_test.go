package publish_test

// One PostgreSQL and one Kafka for the package. Each container ends itself even
// if the test process is killed. A test gets a database of its own and reads
// the topic from the ends it had when the test began.

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"

	"dsp-lab/platform/config"
	"dsp-lab/platform/kafka"
)

const (
	// The images of the other tests of the repository and of deploy/compose.
	postgresImage = "postgres:16.16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93"
	kafkaImage    = "apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7"
	life          = "900" // seconds
	dbPassword    = "test-password-9Q"
	partitions    = 3
)

// childEnv makes the test binary a publisher that dies between the write and
// the mark: the value is the settings of its database.
const childEnv = "DSP_TEST_PUBLISHER_CHILD"

var (
	postgresAddr, brokers string
	kafkaName             string
	containerErr          error
)

func TestMain(m *testing.M) {
	flag.Parse()
	if v := os.Getenv(childEnv); v != "" {
		child(v)
		os.Exit(3) // not reached: the child is killed
	}
	var names []string
	if !testing.Short() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		containerErr = start(ctx, &names)
		cancel()
	}
	code := m.Run()
	for _, name := range names {
		if out, err := exec.Command("docker", "rm", "-f", "-v", name).CombinedOutput(); err != nil &&
			!strings.Contains(string(out), "No such container") {
			fmt.Fprintf(os.Stderr, "remove %s: %v: %s\n", name, err, out)
			code = 1
		}
	}
	if code == 0 {
		if err := goleak.Find(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

func docker(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", args[0], err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// until asks every 100 ms; there is no event to wait for.
func until(ctx context.Context, f func() bool) error {
	for !f() {
		t := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return errors.New("not in time")
		case <-t.C:
		}
	}
	return nil
}

func start(ctx context.Context, names *[]string) error {
	suffix := strings.ToLower(rand.Text()[:8])
	name := "dsp-lab-test-publish-pg-" + suffix
	*names = append(*names, name)
	if _, err := docker(ctx, "run", "-d", "--rm", "--init", "--name", name, "--memory", "384m",
		"-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD="+dbPassword,
		"--entrypoint", "timeout", postgresImage, "-s", "KILL", life,
		"docker-entrypoint.sh", "postgres", "-c", "fsync=off"); err != nil {
		return err
	}
	if err := until(ctx, func() bool {
		_, err := docker(ctx, "exec", name, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres")
		return err == nil
	}); err != nil {
		return fmt.Errorf("PostgreSQL: %w", err)
	}
	out, err := docker(ctx, "port", name, "5432/tcp")
	if err != nil {
		return err
	}
	postgresAddr, _, _ = strings.Cut(out, "\n")

	// The broker advertises its own address, so the port is chosen before start.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	if err := l.Close(); err != nil {
		return err
	}
	kafkaName = "dsp-lab-test-publish-kafka-" + suffix
	*names = append(*names, kafkaName)
	args := []string{"run", "-d", "--rm", "--init", "--name", kafkaName, "--memory", "700m",
		"-p", "127.0.0.1:" + port + ":9092", "--entrypoint", "timeout"}
	for _, env := range []string{
		"KAFKA_HEAP_OPTS=-Xms256m -Xmx320m", "KAFKA_NODE_ID=1", "KAFKA_PROCESS_ROLES=broker,controller",
		"KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
		"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:" + port,
		"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1", "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
	} {
		args = append(args, "-e", env)
	}
	args = append(args, kafkaImage, "-s", "KILL", life, "/__cacert_entrypoint.sh", "/etc/kafka/docker/run")
	if _, err := docker(ctx, args...); err != nil {
		return err
	}
	brokers = "127.0.0.1:" + port
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := until(ctx, func() bool {
		ping, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		return cl.Ping(ping) == nil
	}); err != nil {
		return fmt.Errorf("Kafka: %w", err)
	}
	topics := config.Kafka{Brokers: brokers, Replication: 1, Partitions: config.Partitions{
		Events: 1, Bids: 1, RequestsSample: 1, CampaignUpdates: partitions, AccountUpdates: 1,
	}}
	return until(ctx, func() bool {
		attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		_, _, err := kafka.EnsureTopics(attempt, topics)
		return err == nil
	})
}

// pauseKafka freezes the broker; the returned function, also run at the end of
// the test, thaws it.
func pauseKafka(t *testing.T) (resume func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := docker(ctx, "pause", kafkaName); err != nil {
		t.Fatal(err)
	}
	done := false
	resume = func() {
		if done {
			return
		}
		done = true
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := docker(ctx, "unpause", kafkaName); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(resume)
	return resume
}
