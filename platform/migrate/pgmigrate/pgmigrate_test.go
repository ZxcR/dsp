package pgmigrate

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/goleak"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/internal/containertest"
)

const (
	// The image of deploy/compose.
	image    = "postgres:16.16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93"
	password = "test-password-9Q"
)

// One server for the whole package, a fresh database for each test.
var (
	serverAddr   string
	containerErr error
	// Numbers the databases: with -count the same test runs again on the server.
	databases atomic.Int64
)

func TestMain(m *testing.M) {
	flag.Parse()
	remove := func() error { return nil }
	if !testing.Short() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		serverAddr, remove, containerErr = containertest.Start(ctx, containertest.Spec{
			Name: "postgres", Image: image, Memory: "256m", Port: "5432",
			Args:    []string{"-e", "POSTGRES_PASSWORD=" + password},
			Command: []string{"docker-entrypoint.sh", "postgres"},
			// The first server of the image only initializes the data.
			Ready: []string{"PostgreSQL init process complete", "database system is ready to accept connections"},
		})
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

// database creates an empty database, named after the given name, and returns
// how to reach it and a connection of the test to it.
func database(t *testing.T, name string) (config.Postgres, *pgx.Conn) {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker to start PostgreSQL (use -short to skip): %v", containerErr)
	}
	connect := func(db string) *pgx.Conn {
		cfg, err := connConfig(config.Postgres{Addr: serverAddr, User: "postgres", Database: db}, password)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := pgx.ConnectConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	name = fmt.Sprintf("%s_%d", name, databases.Add(1))
	if _, err := connect("postgres").Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	return config.Postgres{Addr: serverAddr, User: "postgres", Database: name}, connect(name)
}

func sqlFiles(files map[string]string) fstest.MapFS {
	m := fstest.MapFS{}
	for name, body := range files {
		m[name] = &fstest.MapFile{Data: []byte(body)}
	}
	return m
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

func migrateFiles(t *testing.T, cfg config.Postgres, files fs.FS) (string, error) {
	t.Helper()
	var out logBuffer
	err := Run(t.Context(), cfg, password, files, slog.New(slog.NewTextHandler(&out, nil)))
	return out.all.String(), err
}

func scalar[T any](t *testing.T, conn *pgx.Conn, query string) T {
	t.Helper()
	var v T
	if err := conn.QueryRow(t.Context(), query).Scan(&v); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return v
}

// The real files of control and billing apply, and the second run changes nothing.
func TestServiceMigrationsTwice(t *testing.T) {
	for service, table := range map[string]string{"control": "campaign", "billing": "ledger_entry"} {
		t.Run(service, func(t *testing.T) {
			cfg, conn := database(t, "twice_"+service)
			files := os.DirFS("../../../services/" + service + "/migrations")
			out, err := migrateFiles(t, cfg, files)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out, "0001_init.sql") {
				t.Errorf("log: %s", out)
			}
			scalar[int64](t, conn, "SELECT count(*) FROM "+table)
			const state = `SELECT string_agg(x, ',' ORDER BY x) FROM (
SELECT oid::text || relname || xmin::text AS x FROM pg_class WHERE relnamespace = 'public'::regnamespace
UNION ALL SELECT version::text || checksum || applied_at::text FROM schema_migrations) s`
			before := scalar[string](t, conn, state)
			out, err = migrateFiles(t, cfg, files)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out, "no changes") {
				t.Errorf("log of the second run: %s", out)
			}
			if after := scalar[string](t, conn, state); after != before {
				t.Errorf("the second run changed the database:\n%s\n%s", before, after)
			}
		})
	}
}

func TestChangedAndNewer(t *testing.T) {
	cfg, conn := database(t, "changed")
	v2 := map[string]string{"0001_a.sql": "CREATE TABLE a ();", "0002_b.sql": "CREATE TABLE b ();"}
	if _, err := migrateFiles(t, cfg, sqlFiles(v2)); err != nil {
		t.Fatal(err)
	}

	// An older program: a message, not an error.
	out, err := migrateFiles(t, cfg, sqlFiles(map[string]string{"0001_a.sql": v2["0001_a.sql"]}))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "newer than this program") || !strings.Contains(out, "0002_b.sql") {
		t.Errorf("log: %s", out)
	}

	v2["0001_a.sql"] = "CREATE TABLE a (x int);"
	v2["0003_c.sql"] = "CREATE TABLE c ();"
	_, err = migrateFiles(t, cfg, sqlFiles(v2))
	if err == nil || !strings.Contains(err.Error(), "0001_a.sql was changed") {
		t.Fatalf("got %v", err)
	}
	if scalar[bool](t, conn, "SELECT to_regclass('c') IS NOT NULL") {
		t.Error("a new migration ran in spite of the changed one")
	}
}

// A file that fails leaves nothing behind, keeps the earlier files, and runs
// again after it is fixed.
func TestFailureInTheMiddle(t *testing.T) {
	cfg, conn := database(t, "failure")
	files := map[string]string{
		"0001_a.sql": "CREATE TABLE a ();",
		"0002_b.sql": "-- привет\nCREATE TABLE b ();\nSELECT nothing_here;\n",
	}
	_, err := migrateFiles(t, cfg, sqlFiles(files))
	if err == nil || !strings.Contains(err.Error(), "0002_b.sql failed at line 3, nothing of this file was applied") {
		t.Fatalf("got %v", err)
	}
	if !scalar[bool](t, conn, "SELECT to_regclass('a') IS NOT NULL AND to_regclass('b') IS NULL") {
		t.Error("want table a and no table b")
	}
	if n := scalar[int64](t, conn, "SELECT count(*) FROM schema_migrations"); n != 1 {
		t.Errorf("%d journal records", n)
	}
	files["0002_b.sql"] = "CREATE TABLE b ();"
	if _, err := migrateFiles(t, cfg, sqlFiles(files)); err != nil {
		t.Fatal(err)
	}
}

// A file that ends the transaction may leave a part of itself behind: the error
// says so and does not promise that nothing was applied.
func TestFileThatEndsTheTransaction(t *testing.T) {
	for name, body := range map[string]string{
		"commit":             "CREATE TABLE a (); COMMIT;",
		"rollback":           "ROLLBACK; CREATE TABLE a ();",
		"commit_fail":        "CREATE TABLE a (); COMMIT; SELECT 1/0;",
		"commit_begin":       "CREATE TABLE a (); COMMIT; BEGIN; CREATE TABLE b ();",
		"commit_begin_fail":  "CREATE TABLE a (); COMMIT; BEGIN; SELECT 1/0;",
		"rollback_begin":     "ROLLBACK; BEGIN; CREATE TABLE b (); COMMIT; BEGIN;",
		"commit_and_chain":   "CREATE TABLE a (); COMMIT AND CHAIN;",
		"rollback_then_fail": "ROLLBACK; BEGIN; CREATE TABLE a (); COMMIT; SELECT 1/0;",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, conn := database(t, "ends_"+name)
			_, err := migrateFiles(t, cfg, sqlFiles(map[string]string{"0001_a.sql": body}))
			if err == nil || !strings.Contains(err.Error(), "0001_a.sql") {
				t.Fatalf("got %v", err)
			}
			if strings.Contains(err.Error(), "nothing of this file was applied") ||
				!strings.Contains(err.Error(), "check what the file has left") {
				t.Errorf("got %v", err)
			}
			if n := scalar[int64](t, conn, "SELECT count(*) FROM schema_migrations"); n != 0 {
				t.Errorf("%d journal records", n)
			}
		})
	}
}

// The constraints of billing hold in the schema that pgmigrate has applied.
func TestBillingConstraints(t *testing.T) {
	cfg, conn := database(t, "money")
	if _, err := migrateFiles(t, cfg, os.DirFS("../../../services/billing/migrations")); err != nil {
		t.Fatal(err)
	}
	// post writes one operation; the balance is checked at COMMIT.
	post := func(t *testing.T, first, second int64) error {
		t.Helper()
		tx, err := conn.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		var id int64
		if err := tx.QueryRow(t.Context(), "INSERT INTO ledger_tx (kind) VALUES ('topup') RETURNING id").Scan(&id); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(t.Context(),
			"INSERT INTO ledger_entry VALUES ($1, 'bank', $2), ($1, 'advertiser:1', $3)", id, first, second); err != nil {
			t.Fatalf("the entries are refused before COMMIT: %v", err)
		}
		return tx.Commit(t.Context())
	}
	if err := post(t, 100, -99); err == nil || !strings.Contains(err.Error(), "не сбалансирована") {
		t.Errorf("unbalanced operation: %v", err)
	}
	if n := scalar[int64](t, conn, "SELECT count(*) FROM ledger_entry"); n != 0 {
		t.Errorf("%d entries left by the unbalanced operation", n)
	}
	if err := post(t, 100, -100); err != nil {
		t.Errorf("balanced operation: %v", err)
	}

	if _, err := conn.Exec(t.Context(), "INSERT INTO account (advertiser_id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	topup := func() error {
		_, err := conn.Exec(t.Context(), `WITH tx AS (INSERT INTO ledger_tx (kind) VALUES ('topup') RETURNING id)
INSERT INTO topup (idempotency_key, advertiser_id, amount_micros, tx_id) SELECT 'key-1', 1, 100, id FROM tx`)
		return err
	}
	if err := topup(); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if err := topup(); !errors.As(err, &pgErr) || pgErr.ConstraintName != "topup_pkey" {
		t.Errorf("repeated key: %v", err)
	}
	if n := scalar[int64](t, conn, "SELECT count(*) FROM topup"); n != 1 {
		t.Errorf("%d topups", n)
	}
}

// While another session holds the lock a run waits, then applies; a run that
// waits too long gives up.
func TestLock(t *testing.T) {
	cfg, conn := database(t, "lock")
	files := sqlFiles(map[string]string{"0001_a.sql": "CREATE TABLE a ();"})
	if _, err := conn.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		t.Fatal(err)
	}

	err := run(t.Context(), cfg, password, files, slog.New(slog.DiscardHandler),
		limits{run: time.Minute, lockWait: 500 * time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "another migrate is still running") {
		t.Fatalf("got %v", err)
	}

	logs := []*logBuffer{{watch: "waiting", seen: make(chan struct{})}, {watch: "waiting", seen: make(chan struct{})}}
	results := make(chan error, len(logs))
	for _, out := range logs {
		go func() {
			results <- Run(t.Context(), cfg, password, files, slog.New(slog.NewTextHandler(out, nil)))
		}()
	}
	for _, out := range logs {
		select {
		case <-out.seen:
		case err := <-results:
			t.Fatalf("did not wait for the lock: %v", err)
		}
	}
	if scalar[bool](t, conn, "SELECT to_regclass('a') IS NOT NULL") {
		t.Fatal("applied without the lock")
	}
	if _, err := conn.Exec(t.Context(), "SELECT pg_advisory_unlock($1)", lockKey); err != nil {
		t.Fatal(err)
	}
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

func TestTimeLimit(t *testing.T) {
	cfg, conn := database(t, "timelimit")
	err := run(t.Context(), cfg, password, sqlFiles(map[string]string{"0001_a.sql": "CREATE TABLE a (); SELECT pg_sleep(60);"}),
		slog.New(slog.DiscardHandler), limits{run: 2 * time.Second, lockWait: time.Second})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if n := scalar[int64](t, conn, "SELECT count(*) FROM schema_migrations"); n != 0 {
		t.Errorf("%d journal records", n)
	}
}

func TestPasswordNeverInErrors(t *testing.T) {
	cfg, _ := database(t, "passwords")
	const wrong = "wrong-password-7Z"
	err := Run(t.Context(), cfg, wrong, sqlFiles(map[string]string{"0001_a.sql": "SELECT 1;"}), slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "password authentication failed") || strings.Contains(err.Error(), wrong) {
		t.Errorf("got %v", err)
	}
	// The server may quote the text of a statement.
	_, err = migrateFiles(t, cfg, sqlFiles(map[string]string{"0001_a.sql": `SELECT "` + password + `";`}))
	if err == nil || strings.Contains(err.Error(), password) || !strings.Contains(err.Error(), "[hidden]") {
		t.Errorf("got %v", err)
	}
}

func TestSettings(t *testing.T) {
	full := config.Postgres{Addr: "db:5432", User: "u", Database: "d"}
	for _, tt := range []struct {
		name     string
		cfg      config.Postgres
		password config.Secret
		want     string
	}{
		{"nothing", config.Postgres{}, "", "DSP_POSTGRES_ADDR, DSP_POSTGRES_USER, DSP_POSTGRES_DATABASE, DSP_POSTGRES_PASSWORD"},
		{"no password", full, "", "DSP_POSTGRES_PASSWORD"},
		{"no port", config.Postgres{Addr: "db", User: "u", Database: "d"}, "p", "DSP_POSTGRES_ADDR: want host:port"},
		{"bad port", config.Postgres{Addr: "db:x", User: "u", Database: "d"}, "p", "DSP_POSTGRES_ADDR: want host:port"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := connConfig(tt.cfg, tt.password)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("got %v, want %q", err, tt.want)
			}
		})
	}
}
