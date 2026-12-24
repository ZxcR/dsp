package chmigrate

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"go.uber.org/goleak"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/internal/containertest"
)

const (
	// The image of deploy/compose.
	image = "clickhouse/clickhouse-server:26.12-alpine@sha256:60f70857aff98cae9ea2ad17b4e9292ebbabcac8eae2f8c664fed24c8736ee15"

	analyticsPassword = "analytics-password-3K"
	labPassword       = "lab-password-7Q"
)

// One server for the whole package, with the accounts of deploy/compose.
var (
	serverAddr   string
	containerErr error
)

func TestMain(m *testing.M) {
	flag.Parse()
	remove := func() error { return nil }
	if !testing.Short() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		serverAddr, remove, containerErr = start(ctx)
		cancel()
	}
	code := m.Run()
	if err := remove(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	if code == 0 {
		if err := goleak.Find(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

func start(ctx context.Context) (string, func() error, error) {
	users, err := filepath.Abs("../../../deploy/compose/clickhouse/users.xml")
	if err != nil {
		return "", func() error { return nil }, err
	}
	return containertest.Start(ctx, containertest.Spec{
		Name: "clickhouse", Image: image, Memory: "1g", Port: "9000",
		Args: []string{
			"-v", users + ":/etc/clickhouse-server/users.d/zz-dsp-users.xml:ro",
			"-e", "CLICKHOUSE_ANALYTICS_PASSWORD=" + analyticsPassword,
			"-e", "CLICKHOUSE_LAB_PASSWORD=" + labPassword,
		},
		Command: []string{"/entrypoint.sh", "--", "--logger.console=1"},
		Ready:   []string{"Ready for connections"},
	})
}

func connect(t *testing.T, user, password string) driver.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:     []string{serverAddr},
		Auth:     clickhouse.Auth{Username: user, Password: password},
		Settings: clickhouse.Settings{"async_insert": 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// server ends the test without Docker, else it empties the database analytics
// and returns a connection of its owner.
func server(t *testing.T) driver.Conn {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker to start ClickHouse (use -short to skip): %v", containerErr)
	}
	conn := connect(t, "analytics", analyticsPassword)
	run1(t, conn, "DROP DATABASE IF EXISTS analytics SYNC")
	return conn
}

func run1(t *testing.T, conn driver.Conn, query string) {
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

func exists(t *testing.T, conn driver.Conn, table string) bool {
	t.Helper()
	return count(t, conn, "SELECT count() FROM system.tables WHERE database = 'analytics' AND name = '"+table+"'") == 1
}

var analytics = config.ClickHouse{User: "analytics", Database: "analytics"}

func addr() config.ClickHouse {
	cfg := analytics
	cfg.Addr = serverAddr
	return cfg
}

func testLimits() limits {
	return limits{
		run:        time.Minute,
		lockWait:   30 * time.Second,
		lockPoll:   50 * time.Millisecond,
		heartbeat:  200 * time.Millisecond,
		staleAfter: 10 * time.Second,
	}
}

// logBuffer collects the log and reports the first line with watch.
type logBuffer struct {
	all   strings.Builder
	watch string
	seen  chan struct{}
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.all.Write(p)
	if b.watch != "" && strings.Contains(string(p), b.watch) {
		b.watch = ""
		close(b.seen)
	}
	return len(p), nil
}

// writerFunc is called with each line of a log.
type writerFunc func(line string)

func (f writerFunc) Write(p []byte) (int, error) {
	f(string(p))
	return len(p), nil
}

func apply(ctx context.Context, out *logBuffer, files fs.FS, lim limits) error {
	r := &runner{log: slog.New(slog.NewTextHandler(out, nil)), limits: lim}
	return run(ctx, addr(), analyticsPassword, files, r)
}

func sqlFiles(files map[string]string) fstest.MapFS {
	m := fstest.MapFS{}
	for name, body := range files {
		m[name] = &fstest.MapFile{Data: []byte(body)}
	}
	return m
}

// The real files of analytics apply under its own account, the second run
// changes nothing, the refreshable views work with the granted rights, and lab
// can read but not write.
func TestAnalyticsMigrations(t *testing.T) {
	// Read here only for the test cache, which does not see what the container
	// reads. It must be inside a test: the cache ignores files read in TestMain.
	if _, err := os.ReadFile("../../../deploy/compose/clickhouse/users.xml"); err != nil {
		t.Fatal(err)
	}
	conn := server(t)
	files := os.DirFS("../../../services/analytics/migrations")
	var out logBuffer
	if err := apply(t.Context(), &out, files, testLimits()); err != nil {
		t.Fatal(err)
	}
	state := func() (uint64, uint64) {
		return count(t, conn, "SELECT sum(cityHash64(name, toString(uuid), toString(metadata_modification_time))) FROM system.tables WHERE database = 'analytics' AND name != 'migration_lock'"),
			count(t, conn, "SELECT count() FROM analytics.schema_migrations")
	}
	tables, records := state()
	out = logBuffer{}
	if err := apply(t.Context(), &out, files, testLimits()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.all.String(), "no changes") {
		t.Errorf("log: %s", out.all.String())
	}
	if t2, r2 := state(); t2 != tables || r2 != records {
		t.Errorf("the second run changed the database: tables %d to %d, records %d to %d", tables, t2, records, r2)
	}

	run1(t, conn, `INSERT INTO analytics.events (event_type, bid_id, received_at, bid_at, advertiser_id, campaign_id, clear_price_micros)
SELECT 'bill', generateUUIDv4(), now64(3), now64(3) - INTERVAL 3 HOUR, 1, 2, 500`)
	run1(t, conn, `INSERT INTO analytics.events (event_type, bid_id, received_at, bid_at, advertiser_id, campaign_id, clear_price_micros)
SELECT 'bill', generateUUIDv4(), now64(3), now64(3), 1, 2, 700`)
	// The views run as the account that created them. WAIT VIEW reports a
	// failed refresh.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for _, view := range []string{"analytics.report_minute_mv", "analytics.report_late_mv"} {
		for _, q := range []string{"SYSTEM REFRESH VIEW " + view, "SYSTEM WAIT VIEW " + view} {
			if err := conn.Exec(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	if n := count(t, conn, "SELECT toUInt64(sum(spend_micros)) FROM analytics.report_minute FINAL"); n != 1200 {
		t.Errorf("spend in the report %d, want 1200", n)
	}

	lab := connect(t, "lab", labPassword)
	if n := count(t, lab, "SELECT count() FROM analytics.events"); n != 2 {
		t.Errorf("lab reads %d events", n)
	}
	for _, q := range []string{
		"INSERT INTO analytics.events (event_type) VALUES ('bill')",
		"ALTER TABLE analytics.events DELETE WHERE 1",
		"TRUNCATE TABLE analytics.events",
		"DROP TABLE analytics.events",
		"SYSTEM REFRESH VIEW analytics.report_minute_mv",
		"CREATE TABLE analytics.x (a Int8) ENGINE = Memory",
	} {
		if err := lab.Exec(t.Context(), q); errorCode(err) != 497 { // ACCESS_DENIED
			t.Errorf("lab, %s: %v", q, err)
		}
	}
	if err := conn.Exec(t.Context(), "CREATE DATABASE truth_x"); errorCode(err) != 497 {
		t.Errorf("analytics creates a foreign database: %v", err)
	}
	// Both can look for a statement that is still running, and analytics for a
	// failed refresh of its views.
	for name, c := range map[string]driver.Conn{"analytics": conn, "lab": lab} {
		if n := count(t, c, "SELECT count() FROM system.processes WHERE user = currentUser()"); n == 0 {
			t.Errorf("%s does not see its queries", name)
		}
	}
	if n := count(t, conn, "SELECT count() FROM system.view_refreshes WHERE database = 'analytics'"); n != 2 {
		t.Errorf("analytics sees %d refreshable views", n)
	}
	if err := connect(t, "default", "").Ping(t.Context()); err == nil {
		t.Error("the default user can log in")
	}
}

func TestChangedAndNewer(t *testing.T) {
	conn := server(t)
	create := func(name string) string { return "CREATE TABLE analytics." + name + " (x Int8) ENGINE = Memory;" }
	files := map[string]string{"0001_a.sql": create("a"), "0002_b.sql": create("b")}
	if err := apply(t.Context(), &logBuffer{}, sqlFiles(files), testLimits()); err != nil {
		t.Fatal(err)
	}
	var out logBuffer
	if err := apply(t.Context(), &out, sqlFiles(map[string]string{"0001_a.sql": create("a")}), testLimits()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.all.String(), "newer than this program") {
		t.Errorf("log: %s", out.all.String())
	}
	files["0001_a.sql"] += " -- changed"
	files["0003_c.sql"] = create("c")
	err := apply(t.Context(), &logBuffer{}, sqlFiles(files), testLimits())
	if err == nil || !strings.Contains(err.Error(), "0001_a.sql was changed") {
		t.Fatalf("got %v", err)
	}
	if exists(t, conn, "c") {
		t.Error("a new migration ran in spite of the changed one")
	}
}

func TestFailureInTheMiddle(t *testing.T) {
	conn := server(t)
	files := map[string]string{"0001_a.sql": `CREATE TABLE analytics.a (x Int8) ENGINE = Memory;
SELECT nothing_here;
CREATE TABLE analytics.b (x Int8) ENGINE = Memory;`}
	err := apply(t.Context(), &logBuffer{}, sqlFiles(files), testLimits())
	if err == nil || !strings.Contains(err.Error(), "0001_a.sql failed at statement 2 of 3") {
		t.Fatalf("got %v", err)
	}
	if !exists(t, conn, "a") || exists(t, conn, "b") || exists(t, conn, "migration_lock") {
		t.Error("want table a, no table b and no lock")
	}
	// The next run, even of a fixed file, refuses to go on.
	files["0001_a.sql"] = "CREATE TABLE analytics.b (x Int8) ENGINE = Memory;"
	err = apply(t.Context(), &logBuffer{}, sqlFiles(files), testLimits())
	if err == nil || !strings.Contains(err.Error(), "0001_a.sql stopped at statement 2 of 3") ||
		!strings.Contains(err.Error(), "DELETE FROM analytics.schema_migrations WHERE version = 1") {
		t.Fatalf("got %v", err)
	}
	if exists(t, conn, "b") {
		t.Error("a statement ran after the mark")
	}
	// As the message says.
	run1(t, conn, "DELETE FROM analytics.schema_migrations WHERE version = 1")
	if err := apply(t.Context(), &logBuffer{}, sqlFiles(files), testLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestTimeLimit(t *testing.T) {
	server(t)
	files := sqlFiles(map[string]string{"0001_a.sql": "SELECT sleepEachRow(1) FROM numbers(30) SETTINGS max_block_size = 1;"})
	lim := testLimits()
	lim.run = 2 * time.Second
	err := apply(t.Context(), &logBuffer{}, files, lim)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

// Two runs wait for the holder of the lock, then one applies and one finds
// nothing; a silent holder and a long one end the wait with their own messages.
func TestLock(t *testing.T) {
	conn := server(t)
	files := sqlFiles(map[string]string{"0001_a.sql": "CREATE TABLE analytics.a (x Int8) ENGINE = Memory;"})
	run1(t, conn, "CREATE DATABASE analytics")
	held := func() {
		run1(t, conn, "CREATE TABLE analytics.migration_lock (at DateTime64(3, 'UTC')) ENGINE = Memory COMMENT 'other'")
	}

	held()
	lim := testLimits()
	lim.staleAfter = time.Second
	err := apply(t.Context(), &logBuffer{}, files, lim)
	if err == nil || !strings.Contains(err.Error(), "DROP TABLE analytics.migration_lock SYNC") {
		t.Fatalf("silent holder: %v", err)
	}
	// The time of this run ends once it is known to wait, however slow the
	// server is. lockWait itself is covered by TestLockWaitEnds.
	ctx := newSocketOnly(t.Context())
	log := writerFunc(func(line string) {
		if strings.Contains(line, "waiting") {
			ctx.expire()
		}
	})
	r := &runner{log: slog.New(slog.NewTextHandler(log, nil)), limits: beyond()}
	err = run(ctx, addr(), analyticsPassword, files, r)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "another migrate is still running") {
		t.Fatalf("long holder: %v", err)
	}
	if exists(t, conn, "a") || !exists(t, conn, "migration_lock") {
		t.Fatal("a run worked without the lock or removed it")
	}

	logs := []*logBuffer{{watch: "waiting", seen: make(chan struct{})}, {watch: "waiting", seen: make(chan struct{})}}
	results := make(chan error, len(logs))
	for _, out := range logs {
		go func() { results <- apply(t.Context(), out, files, testLimits()) }()
	}
	for _, out := range logs {
		select {
		case <-out.seen:
		case err := <-results:
			t.Fatalf("did not wait for the lock: %v", err)
		}
	}
	run1(t, conn, "DROP TABLE analytics.migration_lock SYNC")
	for range logs {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	all := logs[0].all.String() + logs[1].all.String()
	if strings.Count(all, "msg=applied") != 1 || strings.Count(all, "no changes") != 1 {
		t.Errorf("want one run to apply and one to find nothing:\n%s", all)
	}
}

// A run whose lock was removed by a person and taken by another run stops
// before the next statement.
func TestLockTakenOver(t *testing.T) {
	conn := server(t)
	files := sqlFiles(map[string]string{"0001_a.sql": `CREATE TABLE analytics.a (x Int8) ENGINE = Memory;
CREATE TABLE analytics.b (x Int8) ENGINE = Memory;`})
	r := &runner{log: slog.New(slog.DiscardHandler), limits: testLimits()}
	r.beforeStatement = func(n int) {
		if n != 2 {
			return
		}
		run1(t, conn, "DROP TABLE analytics.migration_lock SYNC")
		run1(t, conn, "CREATE TABLE analytics.migration_lock (at DateTime64(3, 'UTC')) ENGINE = Memory COMMENT 'other'")
	}
	err := run(t.Context(), addr(), analyticsPassword, files, r)
	if err == nil || !strings.Contains(err.Error(), "before statement 2: the lock analytics.migration_lock was taken by another run") {
		t.Fatalf("got %v", err)
	}
	if !exists(t, conn, "a") || exists(t, conn, "b") {
		t.Error("want only the first statement done")
	}
	if !exists(t, conn, "migration_lock") {
		t.Error("the lock of the other run was removed")
	}
}

// The holder of the lock shows life, or a second run would take it for dead.
func TestLockHeartbeat(t *testing.T) {
	conn := server(t)
	files := sqlFiles(map[string]string{"0001_a.sql": "CREATE TABLE analytics.a (x Int8) ENGINE = Memory;"})
	r := &runner{log: slog.New(slog.DiscardHandler), limits: testLimits()}
	var beats uint64
	r.beforeStatement = func(int) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		ticker := time.NewTicker(testLimits().heartbeat)
		defer ticker.Stop()
		for beats < 2 {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				beats = count(t, conn, "SELECT count() FROM analytics.migration_lock")
			}
		}
	}
	if err := run(t.Context(), addr(), analyticsPassword, files, r); err != nil {
		t.Fatal(err)
	}
	if beats < 2 {
		t.Errorf("%d heartbeats while the lock was held", beats)
	}
}

func TestPasswordNeverInErrors(t *testing.T) {
	server(t)
	files := sqlFiles(map[string]string{"0001_a.sql": "SELECT `" + analyticsPassword + "`;"})
	err := Run(t.Context(), addr(), analyticsPassword, files, slog.New(slog.DiscardHandler))
	if err == nil || strings.Contains(err.Error(), analyticsPassword) || !strings.Contains(err.Error(), "[hidden]") {
		t.Errorf("got %v", err)
	}
	const wrong = "wrong-password-7Z"
	err = Run(t.Context(), addr(), wrong, files, slog.New(slog.DiscardHandler))
	if err == nil || strings.Contains(err.Error(), wrong) {
		t.Errorf("got %v", err)
	}
}

func TestSettings(t *testing.T) {
	full := config.ClickHouse{Addr: "db:9000", User: "u", Database: "d"}
	for _, tt := range []struct {
		name     string
		cfg      config.ClickHouse
		password config.Secret
		want     string
	}{
		{"nothing", config.ClickHouse{}, "", "DSP_CLICKHOUSE_ADDR, DSP_CLICKHOUSE_USER, DSP_CLICKHOUSE_DATABASE, DSP_CLICKHOUSE_PASSWORD"},
		{"no port", config.ClickHouse{Addr: "db", User: "u", Database: "d"}, "p", "DSP_CLICKHOUSE_ADDR: want host:port"},
		{"database with a quote", config.ClickHouse{Addr: full.Addr, User: "u", Database: "d; DROP"}, "p", "DSP_CLICKHOUSE_DATABASE"},
		{"complete", full, "p", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := check(tt.cfg, tt.password)
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func TestSplit(t *testing.T) {
	got, err := split("-- a; b\nSELECT ';', \"x;\", `y;`, 'it\\'s;'; /* c; */ ;\n# d;\nSELECT 2")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"-- a; b\nSELECT ';', \"x;\", `y;`, 'it\\'s;'", "# d;\nSELECT 2"}
	if !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
	for sql, message := range map[string]string{
		"SELECT '":        "unterminated ' quote",
		"/* a":            "unterminated /* comment",
		"/* a /* b */ */": "nested",
		"SELECT $$a;b$$;": "heredocs",
	} {
		if _, err := split(sql); err == nil || !strings.Contains(err.Error(), message) {
			t.Errorf("%q: %v", sql, err)
		}
	}
}
