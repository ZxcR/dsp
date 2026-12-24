package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// The test binary runs the program itself, so that the test sees what its
// process does with a signal: the exit code and /readyz.
const asProgram = "BIDDER_TEST_RUN_PROGRAM"

func TestMain(m *testing.M) {
	if os.Getenv(asProgram) != "" {
		os.Args = os.Args[:1]
		main()
	}
	os.Exit(m.Run())
}

type program struct {
	t     *testing.T
	cmd   *exec.Cmd
	lines *bufio.Scanner
	logs  strings.Builder
}

func start(t *testing.T, env ...string) *program {
	t.Helper()
	configs, err := filepath.Abs("../../configs")
	if err != nil {
		t.Fatal(err)
	}
	// Bounds a test that waits for what never comes.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = append([]string{
		asProgram + "=1", "DSP_CONFIG_DIR=" + configs, "DSP_FILES_DIR=" + t.TempDir(),
		"DSP_BIDDER_EVENT_URL=http://tracker", "DSP_TOKEN_KEYS=1:" + strings.Repeat("ab", 32),
		"DSP_BIDDER_HTTP_ADDR=127.0.0.1:0", "DSP_BIDDER_ADMIN_ADDR=127.0.0.1:0",
		// The shortest drain: a pause of 4.3 s.
		"DSP_BIDDER_DRAIN_S=13",
		// A busy machine must not turn the bids of a test into shed.
		"DSP_BIDDER_QUEUE_LIMIT_MS=3600000",
	}, env...)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return &program{t: t, cmd: cmd, lines: bufio.NewScanner(out)}
}

// until reads the log up to the record with this message and returns it.
func (p *program) until(message string) map[string]any {
	p.t.Helper()
	for p.lines.Scan() {
		p.logs.WriteString(p.lines.Text() + "\n")
		var record map[string]any
		if err := json.Unmarshal(p.lines.Bytes(), &record); err != nil {
			p.t.Fatal(err)
		}
		if record["msg"] == message {
			return record
		}
	}
	p.t.Fatalf("no %q in the log:\n%s", message, p.logs.String())
	return nil
}

// addresses waits for the program to be ready.
func (p *program) addresses() (bidAddr, adminAddr string) {
	p.t.Helper()
	admin, _ := p.until("started")["admin_addr"].(string)
	bid, _ := p.until("listening")["http_addr"].(string)
	p.until("ready")
	return bid, admin
}

func (p *program) signal() {
	p.t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		p.t.Fatal(err)
	}
}

// exit reads the rest of the log and returns the exit code.
func (p *program) exit() int {
	p.t.Helper()
	for p.lines.Scan() {
		p.logs.WriteString(p.lines.Text() + "\n")
	}
	_ = p.cmd.Wait()
	return p.cmd.ProcessState.ExitCode()
}

func get(t *testing.T, admin, path string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+admin+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(body)
}

type client struct {
	t *testing.T
	net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(time.Minute))
	return &client{t: t, Conn: c, r: bufio.NewReader(c)}
}

func (c *client) send(data string) {
	c.t.Helper()
	if _, err := io.WriteString(c, data); err != nil {
		c.t.Fatal(err)
	}
}

// begin sends the headers of a request and returns once its handler reads the
// body, which is what "100 Continue" says: the request is in work.
func (c *client) begin() {
	c.t.Helper()
	c.send("POST /openrtb/lab-main HTTP/1.1\r\nHost: b\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\n")
	line, err := c.r.ReadString('\n')
	if err != nil || !strings.Contains(line, " 100 ") {
		c.t.Fatal(line, err)
	}
	if _, err := c.r.ReadString('\n'); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) answer() *http.Response {
	c.t.Helper()
	res, err := http.ReadResponse(c.r, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	_ = res.Body.Close()
	return res
}

const request = "POST /openrtb/lab-main HTTP/1.1\r\nHost: b\r\nContent-Length: 1\r\n\r\n{"

func TestProcessStop(t *testing.T) {
	t.Parallel()
	p := start(t)
	bid, admin := p.addresses()
	if status, _ := get(t, admin, "/readyz"); status != http.StatusOK {
		t.Fatal("ready", status)
	}
	// There is no snapshot yet: ready, and no bids.
	c := dial(t, bid)
	c.send(request)
	if res := c.answer(); res.StatusCode != http.StatusNoContent || res.Close {
		t.Fatal(res.StatusCode, res.Close)
	}

	p.signal()
	p.until("draining")
	if status, _ := get(t, admin, "/readyz"); status != http.StatusServiceUnavailable {
		t.Error("/readyz in the pause:", status)
	}
	c = dial(t, bid)
	c.send(request)
	if res := c.answer(); res.StatusCode != http.StatusNoContent || !res.Close {
		t.Error("a request in the pause:", res.StatusCode, res.Close)
	}
	if code := p.exit(); code != 0 {
		t.Fatal("exit code", code, p.logs.String())
	}
}

// publish writes a snapshot of one campaign (docs/decisions/012).
func publish(t *testing.T, dir string) {
	t.Helper()
	raw, err := proto.Marshal(&dspv1.Snapshot{Version: 1, Campaigns: []*dspv1.Campaign{{
		Id: 1, AdvertiserId: 1, Active: true, Timezone: "UTC", PacingAsap: true,
		Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: 100_000_000, MaxBidMicros: 200_000,
		Creatives: []*dspv1.Creative{{Id: 2, Width: 300, Height: 250, Adomain: "shop.example", ImageUrl: "http://c/1.png"}},
	}}})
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
	pointer := fmt.Sprintf(`{"version":1,"path":"snapshots/1.pb.zst","size":%d,"sha256":"%x"}`, len(data), sum)
	if err := os.Mkdir(filepath.Join(dir, "snapshots"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{"1.pb.zst": data, "current.json": []byte(pointer)} {
		if err := os.WriteFile(filepath.Join(dir, "snapshots", name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// With a snapshot: a bid; at the stop the request in work is answered, and one
// that never ends is cut, which is a failure of the stop.
func TestProcessStopFails(t *testing.T) {
	t.Parallel()
	// An hour to read a body, so that the request hangs.
	dir := t.TempDir()
	publish(t, dir)
	p := start(t, "DSP_FILES_DIR="+dir, "DSP_BIDDER_TMAX_DEFAULT_MS=3600000",
		"DSP_BIDDER_DEBUG_DELAY_MS=1", "DSP_BIDDER_DEBUG_DELAY_SHARE=1")
	bid, admin := p.addresses()
	// The warm-up ran before readiness, left no requests behind and the trace
	// is recorded.
	for _, want := range []string{`"requests":1000,"with_bids":1000`, "answers are delayed on purpose"} {
		if !strings.Contains(p.logs.String(), want) {
			t.Error("no", want, "in", p.logs.String())
		}
	}
	if status, body := get(t, admin, "/metrics"); status != http.StatusOK ||
		!strings.Contains(body, `bidder_requests_total{exchange="lab-main"} 0`) ||
		!strings.Contains(body, "bidder_snapshot_version 1\n") {
		t.Error("metrics after the warm-up", status, body)
	}
	if status, _ := get(t, admin, "/debug/flightrecorder"); status != http.StatusOK {
		t.Error("no trace", status)
	}
	whole := `{"id":"r","tmax":3000000,"imp":[{"id":"1","banner":{"w":300,"h":250}}]}`
	c := dial(t, bid)
	c.send(fmt.Sprintf("POST /openrtb/lab-main HTTP/1.1\r\nHost: b\r\nContent-Length: %d\r\n\r\n%s", len(whole), whole))
	if res := c.answer(); res.StatusCode != http.StatusOK {
		t.Fatal("a bid:", res.StatusCode, p.logs.String())
	}

	finishes := dial(t, bid)
	finishes.begin()
	dial(t, bid).begin() // never ends
	p.signal()
	p.until("draining")
	finishes.send("{")
	if res := finishes.answer(); res.StatusCode != http.StatusBadRequest {
		t.Error("the request in work:", res.StatusCode)
	}
	if code := p.exit(); code != 1 {
		t.Fatal("exit code", code, p.logs.String())
	}
	if !strings.Contains(p.logs.String(), "requests in work were cut") {
		t.Fatal(p.logs.String())
	}
}

// The program is put together as the settings say: the connection reaches the
// measure of the queue, the limit of requests in work, both reserves and the
// delay take effect.
func TestProcessAssembly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	publish(t, dir)
	const delay = 1500 * time.Millisecond // above the write timeout of 1 s
	p := start(t, "DSP_FILES_DIR="+dir, "GOMAXPROCS=2", "DSP_BIDDER_MAX_INFLIGHT_PER_CPU=1",
		"DSP_BIDDER_TMAX_DEFAULT_MS=3000000",
		"DSP_BIDDER_NETWORK_RESERVE_MS=1000000", "DSP_BIDDER_SAFETY_RESERVE_MS=1000000",
		"DSP_BIDDER_DEBUG_DELAY_MS=1500", "DSP_BIDDER_DEBUG_DELAY_SHARE=1")
	bid, admin := p.addresses()

	// With tmax of 3000 s something is left after the two reserves of 1000 s,
	// with 2000 s nothing is: with either reserve lost it would be a bid.
	c := dial(t, bid)
	for _, want := range []struct{ tmax, status int }{{3_000_000, http.StatusOK}, {2_000_000, http.StatusNoContent}} {
		body := fmt.Sprintf(`{"id":"r","tmax":%d,"imp":[{"id":"1","banner":{"w":300,"h":250}}]}`, want.tmax)
		before := time.Now()
		c.send(fmt.Sprintf("POST /openrtb/lab-main HTTP/1.1\r\nHost: b\r\nContent-Length: %d\r\n\r\n%s", len(body), body))
		if res := c.answer(); res.StatusCode != want.status {
			t.Error("tmax", want.tmax, "status", res.StatusCode)
		}
		if took := time.Since(before); took < delay {
			t.Error("answered after", took, "with a delay of", delay)
		}
	}

	// Two processors and one request for each: the third is one too many.
	dial(t, bid).begin()
	dial(t, bid).begin()
	c.send(request)
	if res := c.answer(); res.StatusCode != http.StatusNoContent {
		t.Error("the third request:", res.StatusCode)
	}
	_, metrics := get(t, admin, "/metrics")
	for _, want := range []string{
		`bidder_nobid_total{exchange="lab-main",reason="shed"} 1`,
		"bidder_inflight 2\n",
		// Every request came over a socket whose wait was measured.
		"bidder_queue_wait_unknown_total 0\n",
		`bidder_engine_seconds_count{stage="queue"} 5`,
	} {
		if !strings.Contains(metrics, want) {
			t.Error("no", want, "in the metrics")
		}
	}
}
