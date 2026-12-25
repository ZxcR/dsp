package kafka

import (
	"bufio"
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
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"
)

const (
	image         = "apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7"
	containerLife = "600" // seconds: the container ends itself even if the test is killed
)

// One broker for the whole package.
var (
	containerName string
	brokerAddr    string
	containerErr  error
)

func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Short() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		containerErr = startKafka(ctx)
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

func startKafka(ctx context.Context) error {
	// The broker advertises its own address, so the port is chosen before start.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	if err := l.Close(); err != nil {
		return err
	}
	name := "dsp-lab-test-kafka-" + strings.ToLower(rand.Text()[:8])
	args := []string{
		"run", "-d", "--rm", "--init", "--name", name,
		"--memory", "700m", "-p", "127.0.0.1:" + port + ":9092",
		"--entrypoint", "timeout",
	}
	for _, env := range []string{
		"KAFKA_HEAP_OPTS=-Xms256m -Xmx320m",
		"KAFKA_NODE_ID=1",
		"KAFKA_PROCESS_ROLES=broker,controller",
		"KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:9094",
		// The broker calls itself for transactions, and the port of the host
		// is not reachable from inside the container.
		"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:" + port + ",INTERNAL://localhost:9094",
		"KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
		"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT",
		"KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
		"KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=4",
		"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
		"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
		"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
		"KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
	} {
		args = append(args, "-e", env)
	}
	args = append(args, image, "-s", "KILL", containerLife, "/__cacert_entrypoint.sh", "/etc/kafka/docker/run")
	containerName = name // remove it even if run fails half way
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		containerName = ""
		return fmt.Errorf("docker run: %w: %s", err, out)
	}
	brokerAddr = "127.0.0.1:" + port
	if err := waitStarted(ctx, name); err != nil {
		return err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokerAddr))
	if err != nil {
		return err
	}
	defer cl.Close()
	return cl.Ping(ctx)
}

// waitStarted follows the container log until the broker says it is up.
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
		if strings.Contains(lines.Text(), "Kafka Server started") {
			return nil
		}
		tail = append(tail, lines.Text())
		tail = tail[max(0, len(tail)-20):]
	}
	return errors.New("the broker did not start:\n" + strings.Join(tail, "\n"))
}

// broker returns the address of the test broker, or ends the test.
func broker(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker to start Kafka (use -short to skip): %v", containerErr)
	}
	return brokerAddr
}

// pause freezes the broker until the end of the test.
func pause(t *testing.T) {
	t.Helper()
	// A detached guard unfreezes the container if the test process is killed:
	// the timeout inside a paused container cannot act.
	guard := exec.Command("sh", "-c", "sleep 90; docker unpause "+containerName+" >/dev/null 2>&1")
	guard.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := guard.Start(); err != nil {
		t.Fatal(err)
	}
	docker(t, "pause", containerName)
	t.Cleanup(func() {
		docker(t, "unpause", containerName)
		_ = syscall.Kill(-guard.Process.Pid, syscall.SIGKILL)
		_ = guard.Wait()
	})
}

func docker(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		t.Errorf("docker %v: %v: %s", args, err, out)
	}
}

func deadline(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func admin(t *testing.T) *kadm.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker(t)), kgo.MetadataMinAge(metadataAge))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

// testTopic creates a topic of its own for a test.
func testTopic(t *testing.T, partitions int) Topic {
	t.Helper()
	spec := Topic{Name: "test-" + strings.ToLower(rand.Text()[:10]), Compression: LZ4, Acks: AcksAll}
	ctx := deadline(t, 30*time.Second)
	adm := admin(t)
	w := wantedTopic{name: spec.Name, partitions: partitions, replicas: 1}
	if err := create(ctx, adm, w); err != nil {
		t.Fatal(err)
	}
	if err := waitVisible(ctx, adm, []string{spec.Name}); err != nil {
		t.Fatal(err)
	}
	return spec
}
