package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/kafka"
)

const (
	image         = "apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7"
	containerLife = "600" // seconds: the container ends itself even if the test is killed
)

// One broker for the tests of the package, started by the first that needs it.
// They share the one topic that the bidder reads, so none of them is parallel.
var (
	brokerOnce    sync.Once
	containerName string
	brokerAddr    string
	brokerErr     error
)

func broker(t *testing.T) string {
	t.Helper()
	flag.Parse()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	brokerOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		brokerErr = startKafka(ctx)
	})
	if brokerErr != nil {
		t.Fatalf("this test needs a working Docker to start Kafka (use -short to skip): %v", brokerErr)
	}
	return brokerAddr
}

func removeBroker(code int) int {
	if containerName == "" {
		return code
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", "-v", containerName).CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "remove %s: %v: %s\n", containerName, err, out)
		return 1
	}
	return code
}

func startKafka(ctx context.Context) error {
	// The broker advertises its own address, so the port is chosen before start.
	l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	if err := l.Close(); err != nil {
		return err
	}
	name := "dsp-lab-test-kafka-bidder-" + strings.ToLower(rand.Text()[:8])
	args := []string{
		"run", "-d", "--rm", "--init", "--name", name,
		"--memory", "700m", "-p", "127.0.0.1:" + port + ":9092",
		"--entrypoint", "timeout",
	}
	for _, env := range []string{
		"KAFKA_HEAP_OPTS=-Xms256m -Xmx320m",
		"KAFKA_NODE_ID=1",
		"KAFKA_PROCESS_ROLES=broker,controller",
		"KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
		"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:" + port,
		"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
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
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokerAddr))
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		if err = cl.Ping(ctx); err == nil || ctx.Err() != nil {
			return err
		}
		<-time.After(200 * time.Millisecond)
	}
}

// pauseBroker freezes the broker until the returned function is called, or the
// test ends.
func pauseBroker(t *testing.T) (unpause func()) {
	t.Helper()
	// A detached guard unfreezes the container if the test process is killed:
	// the timeout inside a paused container cannot act.
	guard := exec.Command("sh", "-c", "sleep 90; docker unpause "+containerName+" >/dev/null 2>&1")
	guard.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := guard.Start(); err != nil {
		t.Fatal(err)
	}
	docker(t, "pause", containerName)
	unpause = sync.OnceFunc(func() {
		docker(t, "unpause", containerName)
		_ = syscall.Kill(-guard.Process.Pid, syscall.SIGKILL)
		_ = guard.Wait()
	})
	t.Cleanup(unpause)
	return unpause
}

func docker(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		t.Errorf("docker %v: %v: %s", args, err, out)
	}
}

// topic is campaign.updates, made anew for a test.
type topic struct {
	t          *testing.T
	broker     string
	partitions int
	producer   *kafka.Producer
}

func newTopic(t *testing.T, partitions int) *topic {
	t.Helper()
	top := &topic{t: t, broker: broker(t), partitions: partitions}
	top.create()
	t.Cleanup(top.close)
	return top
}

func (top *topic) close() {
	if top.producer == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = top.producer.Close(ctx) // what a stopped broker never took
}

// create deletes the topic, if there is one, and makes it again, with a new
// producer: the old one knows the topic that is gone. Nothing may be writing.
func (top *topic) create() {
	t := top.t
	t.Helper()
	top.close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(top.broker))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	admin := kadm.NewClient(cl)
	if _, err := admin.DeleteTopics(ctx, kafka.CampaignUpdates); err != nil {
		t.Fatal(err)
	}
	compact := "compact"
	for {
		_, err := admin.CreateTopic(ctx, int32(top.partitions), 1,
			map[string]*string{"cleanup.policy": &compact}, kafka.CampaignUpdates)
		if err == nil {
			break
		}
		// The deletion takes a moment.
		if !errors.Is(err, kerr.TopicAlreadyExists) || ctx.Err() != nil {
			t.Fatal(err)
		}
		<-time.After(100 * time.Millisecond)
	}
	until(t, 20*time.Second, "the leaders of the topic", func() bool {
		ends, err := admin.ListEndOffsets(ctx, kafka.CampaignUpdates)
		return err == nil && ends.Error() == nil && len(ends[kafka.CampaignUpdates]) == top.partitions
	})
	producer, err := kafka.NewProducer(top.broker, kafka.CampaignUpdates)
	if err != nil {
		t.Fatal(err)
	}
	top.producer = producer
}

func (top *topic) send(partition int32, updates ...*dspv1.CampaignUpdate) {
	top.t.Helper()
	if err := top.produce(partition, updates...); err != nil {
		top.t.Error(err)
	}
}

func (top *topic) produce(partition int32, updates ...*dspv1.CampaignUpdate) error {
	msgs := make([]kafka.Message, len(updates))
	for i, u := range updates {
		value, err := proto.Marshal(u)
		if err != nil {
			return err
		}
		key := "hb"
		switch v := u.GetUpdate().(type) {
		case *dspv1.CampaignUpdate_Upsert:
			key = "c" + strconv.Itoa(int(v.Upsert.GetId()))
		case *dspv1.CampaignUpdate_KillSwitch:
			key = "ks"
		}
		msgs[i] = kafka.Message{Key: []byte(key), Value: value}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return top.producer.ProduceTo(ctx, partition, msgs...)
}

func upsert(c *dspv1.Campaign) *dspv1.CampaignUpdate {
	return &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: c}}
}

func beat(age time.Duration) *dspv1.CampaignUpdate {
	return &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Heartbeat{
		Heartbeat: &dspv1.Heartbeat{AtMs: time.Now().Add(-age).UnixMilli()},
	}}
}

func (top *topic) heartbeat(partition int32, age time.Duration) {
	top.t.Helper()
	top.send(partition, beat(age))
}

// every calls f at each tick until the returned function is called or the test
// ends; that function waits for the last call.
func every(t *testing.T, d time.Duration, f func()) (stop func()) {
	done, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(d)
		defer ticker.Stop()
		for {
			f()
			select {
			case <-ticker.C:
			case <-done:
				return
			}
		}
	}()
	stop = sync.OnceFunc(func() { close(done); <-finished })
	t.Cleanup(stop)
	return stop
}

// control writes heartbeats into the partitions that the returned function says
// are alive. A failed write is not an error: a test may stop Kafka.
func (top *topic) control(alive func(partition int32) bool) (stop func()) {
	return every(top.t, 200*time.Millisecond, func() {
		for p := range int32(top.partitions) {
			if alive == nil || alive(p) {
				_ = top.produce(p, beat(0))
			}
		}
	})
}

func (top *topic) offsets() []*dspv1.PartitionOffset {
	top.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ends, err := top.producer.PartitionEnds(ctx)
	if err != nil {
		top.t.Fatal(err)
	}
	var out []*dspv1.PartitionOffset
	for p := range int32(top.partitions) {
		out = append(out, &dspv1.PartitionOffset{Partition: p, NextOffset: ends[p]})
	}
	return out
}

// writeSnapshot writes a snapshot as docs/decisions/012-snapshot-files.md says.
func writeSnapshot(t *testing.T, dir string, s *dspv1.Snapshot) {
	t.Helper()
	raw, err := proto.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	data := enc.EncodeAll(raw, nil)
	_ = enc.Close()
	sum := sha256.Sum256(data)
	name := fmt.Sprintf("%d.pb.zst", s.GetVersion())
	pointer := fmt.Sprintf(`{"version":%d,"path":"snapshots/%s","size":%d,"sha256":"%x"}`,
		s.GetVersion(), name, len(data), sum)
	if err := os.MkdirAll(filepath.Join(dir, "snapshots"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, file := range []struct {
		name    string
		content []byte
	}{{name, data}, {"current.json", []byte(pointer)}} {
		path := filepath.Join(dir, "snapshots", file.name)
		if err := os.WriteFile(path+".tmp", file.content, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			t.Fatal(err)
		}
	}
}

// until waits for the condition and ends the test if it does not come.
func until(t *testing.T, limit time.Duration, what string, ok func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for !ok() {
		if time.Since(start) > limit {
			t.Fatal("no " + what + " in " + limit.String())
		}
		<-time.After(10 * time.Millisecond)
	}
	return time.Since(start)
}

// tail keeps reading the log of a program, so that it never blocks on a full
// pipe, and tells of the records it met.
type tail struct {
	mu    sync.Mutex
	lines []string
	ended chan struct{}
}

func (p *program) follow() *tail {
	out := &tail{ended: make(chan struct{})}
	go func(lines *bufio.Scanner) {
		defer close(out.ended)
		for lines.Scan() {
			out.mu.Lock()
			out.lines = append(out.lines, lines.Text())
			out.mu.Unlock()
		}
	}(p.lines)
	return out
}

func (l *tail) has(part string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, part) {
			return true
		}
	}
	return false
}

func (l *tail) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines[max(0, len(l.lines)-40):], "\n")
}
