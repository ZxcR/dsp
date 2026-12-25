package truth

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"dsp-lab/lab/internal/chmigrate"
	"dsp-lab/lab/migrations"
)

const image = "clickhouse/clickhouse-server:26.12-alpine@sha256:60f70857aff98cae9ea2ad17b4e9292ebbabcac8eae2f8c664fed24c8736ee15"

// startClickHouse runs a server that ends itself after 300 s even if the test
// is killed; the test removes it.
func startClickHouse(t *testing.T) chmigrate.Config {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	name := "dsp-lab-test-truth-" + strings.ToLower(rand.Text()[:8])
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, "docker", "rm", "-f", "-v", name).CombinedOutput(); err != nil {
			t.Errorf("remove %s: %v: %s", name, err, out)
		}
	})
	const user, password = "lab", "lab-password-7Q"
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "--init", "--name", name,
		"--memory", "1g", "-p", "127.0.0.1::9000",
		"-e", "CLICKHOUSE_USER="+user, "-e", "CLICKHOUSE_PASSWORD="+password,
		"--entrypoint", "timeout", image, "-s", "KILL", "300", "/entrypoint.sh",
		"--", "--logger.console=1").CombinedOutput()
	if err != nil {
		t.Fatalf("docker run (use -short to skip): %v: %s", err, out)
	}
	if err := waitStarted(ctx, name); err != nil {
		t.Fatal(err)
	}
	out, err = exec.CommandContext(ctx, "docker", "port", name, "9000/tcp").Output()
	if err != nil {
		t.Fatal(err)
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
	return chmigrate.Config{Addr: addr, User: user, Password: password}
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
	lines := bufio.NewScanner(out)
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		if strings.Contains(lines.Text(), "Ready for connections") {
			return nil
		}
	}
	return errors.New("ClickHouse did not start")
}

// The table of the migration takes the rows as they are, with a full batch in
// each query.
func TestClickHouse(t *testing.T) {
	cfg := startClickHouse(t)
	ctx := t.Context()
	log := slog.New(slog.DiscardHandler)
	if err := chmigrate.Run(ctx, cfg, migrations.Files, log, time.Now); err != nil {
		t.Fatal(err)
	}
	store, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	at := time.Date(2030, 1, 8, 12, 0, 0, 123_456_000, time.UTC)
	full := Row{
		SentAt: at, RequestID: "r-full", Outcome: Won, LatencyUs: 4_294_967_295,
		BidID: "0193f2f0c1d27c3a8b4e5f6a7b8c9d0e", CampaignID: 4_000_000_000, BidPriceMicros: 9_007_199_254_740_993,
		CompetitorMicros: 9_007_199_254_740_992, FloorMicros: 15, CompetitorMu: 10.5, CompetitorSigma: 0.7,
		ClearPriceMicros: 9_007_199_254_740_993, Billed: 1, Clicked: 1, Converted: 1, TrueCTR: 0.25, TrueCVR: 0.5,
	}
	rows := []Row{full}
	ids := []string{full.RequestID}
	for i, outcome := range []string{Timeout, Nobid, Invalid, Lost} {
		rows = append(rows, Row{SentAt: at, RequestID: "r-" + strconv.Itoa(i), Outcome: outcome, BidID: NoBidID})
	}
	for i := len(rows); i < DefaultLimits.Batch; i++ {
		rows = append(rows, Row{SentAt: at, RequestID: fmt.Sprintf("%032d", i), Outcome: Nobid, BidID: NoBidID})
	}
	for _, r := range rows[1:] {
		ids = append(ids, r.RequestID)
	}
	if err := store.Insert(ctx, "run-1", rows); err != nil {
		t.Fatal(err)
	}
	for run, want := range map[string]uint64{"run-1": uint64(len(rows)), "run-2": 0} {
		if n, err := store.Count(ctx, run); err != nil || n != want {
			t.Error(run, n, err)
		}
		if n, err := store.Present(ctx, run, ids); err != nil || n != want {
			t.Error(run, "present:", n, err)
		}
	}

	var got string
	err = store.conn.QueryRow(ctx, `SELECT concat(toString(sent_at), ' ', toString(outcome), ' ', toString(latency_us), ' ',
		toString(bid_id), ' ', toString(campaign_id), ' ', toString(bid_price_micros), ' ', toString(competitor_micros), ' ',
		toString(floor_micros), ' ', toString(competitor_mu), ' ', toString(competitor_sigma), ' ',
		toString(clear_price_micros), ' ', toString(billed), toString(clicked), toString(converted), ' ',
		toString(true_ctr), ' ', toString(true_cvr))
		FROM truth.auctions WHERE request_id = 'r-full'`).Scan(&got)
	const want = "2030-01-08 12:00:00.123456 won 4294967295 0193f2f0-c1d2-7c3a-8b4e-5f6a7b8c9d0e 4000000000 " +
		"9007199254740993 9007199254740992 15 10.5 0.7 9007199254740993 111 0.25 0.5"
	if err != nil || got != want {
		t.Errorf("%v\n got %s\nwant %s", err, got, want)
	}

	// The writer against the real table.
	w := NewWriter(store, "run-3", DefaultLimits, log)
	for _, r := range rows[:10] {
		w.Add(r)
	}
	closeCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if report := w.Close(closeCtx); report.Problem() != "" || report.InTable != 10 {
		t.Errorf("%+v", report)
	}

	// The spend is of the won rows only; an invalid row holds what the DSP sent.
	money := []Row{
		{SentAt: at, RequestID: "a", Outcome: Won, BidID: NoBidID},
		{SentAt: at, RequestID: "b", Outcome: Won, BidID: NoBidID},
		{SentAt: at, RequestID: "c", Outcome: Invalid, BidID: NoBidID},
		{SentAt: at, RequestID: "d", Outcome: Timeout, BidID: NoBidID},
	}
	money[0].ClearPriceMicros, money[1].ClearPriceMicros = 9_007_199_254_740_993, 2
	money[2].ClearPriceMicros, money[3].ClearPriceMicros = 1_000_000, 1_000_000
	if err := store.Insert(ctx, "41", money); err != nil {
		t.Fatal(err)
	}
	want41 := Totals{Rows: 4, Won: 2, Invalid: 1, Timeout: 1, SpendMicros: 9_007_199_254_740_995}
	if got, err := store.Totals(ctx, "41"); err != nil || got != want41 {
		t.Error(got, err)
	}
	if got, err := store.Totals(ctx, "no-such-run"); err != nil || got != (Totals{}) {
		t.Error(got, err)
	}
	if n, err := store.LastRun(ctx); err != nil || n != 41 {
		t.Error("last run:", n, err)
	}

	// A spend that does not fit Int64 is an error, never a wrapped number.
	huge := []Row{
		{SentAt: at, RequestID: "a", Outcome: Won, BidID: NoBidID, ClearPriceMicros: 9_000_000_000_000_000_000},
		{SentAt: at, RequestID: "b", Outcome: Won, BidID: NoBidID, ClearPriceMicros: 9_000_000_000_000_000_000},
	}
	if err := store.Insert(ctx, "42", huge); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Totals(ctx, "42"); err == nil {
		t.Error("an overflow passed:", got.SpendMicros)
	}

	// No error quotes the password.
	wrong := cfg
	wrong.Password = "hunter2hunter2"
	bad, err := Open(wrong)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bad.Close() }()
	if _, err := bad.Count(ctx, "run-1"); err == nil || strings.Contains(err.Error(), wrong.Password) {
		t.Error(err)
	}
}
