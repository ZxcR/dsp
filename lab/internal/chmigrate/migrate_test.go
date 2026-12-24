package chmigrate

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"dsp-lab/lab/migrations"
)

const helperEnv = "CHMIGRATE_TEST_HELPER"

// helper is a run that stops for ever before the second statement, to be killed
// with SIGKILL while it holds the lock.
func helper() {
	serverAddr = os.Getenv(helperEnv)
	r := &runner{log: slog.New(slog.DiscardHandler), limits: testLimits(), now: time.Now}
	r.beforeStatement = func(_ migration, statement int) {
		if statement == 2 {
			fmt.Println("holding")
			_, _ = io.Copy(io.Discard, os.Stdin) // ends with the parent at the latest
			os.Exit(1)
		}
	}
	err := run(context.Background(), labConfig(), files(twoTables), r)
	fmt.Println("the run ended:", err)
	os.Exit(1)
}

const (
	twoTables = "CREATE TABLE truth.a (x UInt8) ENGINE = Memory; CREATE TABLE truth.b (x UInt8) ENGINE = Memory;"
	tableC    = "CREATE TABLE truth.c (x UInt8) ENGINE = Memory"
)

// files makes migrations 0001_m.sql, 0002_m.sql and so on.
func files(bodies ...string) fstest.MapFS {
	fsys := fstest.MapFS{}
	for i, body := range bodies {
		fsys[fmt.Sprintf("%04d_m.sql", i+1)] = &fstest.MapFile{Data: []byte(body)}
	}
	return fsys
}

func migrate(t *testing.T, fsys fstest.MapFS) (string, error) {
	t.Helper()
	log := &messages{}
	err := run(t.Context(), labConfig(), fsys, newRunner(log))
	return log.all.String(), err
}

func wantError(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("no error")
	}
	for _, part := range parts {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error %q has no %q", err, part)
		}
	}
}

const (
	tables  = "SELECT count() FROM system.tables WHERE database = 'truth' AND name = "
	records = "SELECT count() FROM " + journal
)

func TestRealMigrationsTwice(t *testing.T) {
	for _, user := range []string{labUser, minUser} {
		t.Run(user, func(t *testing.T) {
			admin := server(t)
			cfg := labConfig()
			cfg.User = user

			first := &messages{}
			if err := Run(t.Context(), cfg, migrations.Files, slog.New(slog.NewJSONHandler(first, nil)), time.Now); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(first.all.String(), `"migration":"0001_init.sql"`) {
				t.Errorf("log: %s", first.all.String())
			}
			if n := count(t, admin, tables+"'auctions'"); n != 1 {
				t.Fatalf("truth.auctions: %d", n)
			}
			if n := count(t, admin, records+" WHERE applied AND version = 1 AND name = '0001_init.sql' "+
				"AND length(checksum) = 64 AND at > now() - INTERVAL 1 HOUR"); n != 1 {
				t.Errorf("applied records: %d", n)
			}
			before := count(t, admin, records)

			second := &messages{}
			if err := Run(t.Context(), cfg, migrations.Files, slog.New(slog.NewJSONHandler(second, nil)), time.Now); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(second.all.String(), "no changes") || strings.Contains(second.all.String(), `"msg":"applied"`) {
				t.Errorf("log of the second run: %s", second.all.String())
			}
			if after := count(t, admin, records); after != before {
				t.Errorf("the journal grew from %d to %d rows", before, after)
			}
			if n := count(t, admin, tables+"'migration_lock'"); n != 0 {
				t.Error("the lock is left")
			}
		})
	}
}

func TestOrderAndNewMigration(t *testing.T) {
	admin := server(t)
	// The second migration needs the table of the first one.
	const first, second = "CREATE TABLE truth.a (x UInt8) ENGINE = Memory", "INSERT INTO truth.a VALUES (1)"
	if _, err := migrate(t, files(first)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := migrate(t, files(first, second)); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, admin, "SELECT count() FROM truth.a"); n != 1 {
		t.Errorf("rows: %d", n)
	}
}

func TestChangedFileStopsEverything(t *testing.T) {
	admin := server(t)
	if _, err := migrate(t, files(twoTables)); err != nil {
		t.Fatal(err)
	}
	_, err := migrate(t, files(twoTables+" ", tableC))
	wantError(t, err, "0001_m.sql", "changed", "nothing was executed")
	if n := count(t, admin, tables+"'c'"); n != 0 {
		t.Error("the next migration ran")
	}
}

func TestRenamedFile(t *testing.T) {
	server(t)
	if _, err := migrate(t, files(twoTables)); err != nil {
		t.Fatal(err)
	}
	_, err := migrate(t, fstest.MapFS{"0001_other.sql": &fstest.MapFile{Data: []byte(twoTables)}})
	wantError(t, err, "0001_m.sql", "0001_other.sql")
}

func TestOlderProgramOnNewerDatabase(t *testing.T) {
	server(t)
	if _, err := migrate(t, files(twoTables, tableC)); err != nil {
		t.Fatal(err)
	}
	log, err := migrate(t, files(twoTables))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(log, "older version") || !strings.Contains(log, "0002_m.sql") {
		t.Errorf("log: %s", log)
	}
}

func TestFailureHalfWay(t *testing.T) {
	admin := server(t)
	broken := "CREATE TABLE truth.a (x UInt8) ENGINE = Memory;\nCREATE TABLE truth.b (x NoSuchType) ENGINE = Memory;\n" + tableC
	_, err := migrate(t, files(broken))
	wantError(t, err, "0001_m.sql", "statement 2 of 3", "NoSuchType")
	if n := count(t, admin, tables+"'migration_lock'"); n != 0 {
		t.Error("the lock is left")
	}

	// Neither the same file nor a repaired one runs before a person has acted.
	repaired := strings.Replace(broken, "NoSuchType", "UInt8", 1)
	for _, body := range []string{broken, repaired} {
		_, err = migrate(t, files(body, "CREATE TABLE truth.d (x UInt8) ENGINE = Memory"))
		wantError(t, err, "0001_m.sql", "statement 2 of 3", "no transactions", "DELETE FROM "+journal+" WHERE version = 1")
		if n := count(t, admin, tables+"'b'") + count(t, admin, tables+"'c'") + count(t, admin, tables+"'d'"); n != 0 {
			t.Fatalf("something ran after the failure: %d tables", n)
		}
	}

	wantError(t, err, "("+runningQueries+")")

	// What the message says is enough, with the rights of the lab account.
	lab, err := open(labUser, labPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lab.Close() }()
	exec1(t, lab, runningQueries)
	exec1(t, lab, "DROP TABLE truth.a")
	exec1(t, lab, "DELETE FROM "+journal+" WHERE version = 1")
	if _, err := migrate(t, files(repaired)); err != nil {
		t.Fatal(err)
	}
	if n := count(t, admin, tables+"'c'"); n != 1 {
		t.Error("the repaired file did not run")
	}
}

func TestSecondRunWaits(t *testing.T) {
	admin := server(t)
	holding, release := make(chan struct{}), make(chan struct{})
	first := newRunner(&messages{})
	first.beforeStatement = func(_ migration, statement int) {
		if statement == 1 {
			close(holding)
			<-release
		}
	}
	errFirst := make(chan error, 1)
	go func() { errFirst <- run(t.Context(), labConfig(), files(twoTables), first) }()
	select {
	case <-holding:
	case err := <-errFirst:
		t.Fatal(err)
	}

	log := &messages{watch: "waiting for the lock", seen: make(chan struct{})}
	seen := log.seen
	errSecond := make(chan error, 1)
	go func() { errSecond <- run(t.Context(), labConfig(), files(twoTables), newRunner(log)) }()
	select {
	case <-seen:
	case err := <-errSecond:
		t.Fatalf("the second run did not wait: %v", err)
	}
	close(release)
	if err := <-errFirst; err != nil {
		t.Fatal(err)
	}
	if err := <-errSecond; err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(log.all.String(), "no changes") {
		t.Errorf("log of the second run: %s", log.all.String())
	}
	if n := count(t, admin, records); n != 3 { // two starts and one end
		t.Errorf("journal rows: %d", n)
	}
}

// A holder that is alive is never called dead, however long it works: the other
// run still waits after several staleAfter.
func TestLiveHolderIsNotDead(t *testing.T) {
	admin := server(t)
	holding, release := make(chan struct{}), make(chan struct{})
	first := newRunner(&messages{})
	first.beforeStatement = func(_ migration, statement int) {
		if statement == 1 {
			close(holding)
			<-release
		}
	}
	errFirst := make(chan error, 1)
	go func() { errFirst <- run(t.Context(), labConfig(), files(twoTables), first) }()
	select {
	case <-holding:
	case err := <-errFirst:
		t.Fatal(err)
	}
	log := &messages{watch: "waiting for the lock", seen: make(chan struct{})}
	seen := log.seen
	second := newRunner(log)
	second.limits.staleAfter = 4 * time.Second
	errSecond := make(chan error, 1)
	go func() { errSecond <- run(t.Context(), labConfig(), files(twoTables), second) }()
	select {
	case <-seen:
	case err := <-errSecond:
		t.Fatalf("the second run did not wait: %v", err)
	}
	// The server counts the time, about 6 seconds, and the second run polls
	// all of it.
	exec1(t, admin, "SELECT sleepEachRow(1) FROM numbers(6) SETTINGS max_block_size = 1")
	select {
	case err := <-errSecond:
		t.Fatalf("the second run stopped waiting: %v", err)
	default:
	}
	close(release)
	if err := <-errFirst; err != nil {
		t.Fatal(err)
	}
	if err := <-errSecond; err != nil {
		t.Fatal(err)
	}
}

// lockWait ends the wait with a deadline. How far a slow server lets the second
// run get in this time is not known, so only that is asked of every outcome.
func TestWaitForTheLockEnds(t *testing.T) {
	server(t)
	holding, release := make(chan struct{}), make(chan struct{})
	first := newRunner(&messages{})
	first.beforeStatement = func(_ migration, statement int) {
		if statement == 1 {
			close(holding)
			<-release
		}
	}
	errFirst := make(chan error, 1)
	go func() { errFirst <- run(t.Context(), labConfig(), files(twoTables), first) }()
	select {
	case <-holding:
	case err := <-errFirst:
		t.Fatal(err)
	}
	log := &messages{}
	second := newRunner(log)
	second.limits.lockWait = 2 * time.Second // below staleAfter
	err := run(t.Context(), labConfig(), files(twoTables), second)
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("not a deadline: %v", err)
	}
	if strings.Contains(log.all.String(), "waiting for the lock") {
		wantError(t, err, "still running")
	}
	if err := <-errFirst; err != nil {
		t.Fatal(err)
	}
}

func TestLockOfAKilledRun(t *testing.T) {
	admin := server(t)
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), helperEnv+"="+serverAddr)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close() }()
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(out).ReadString('\n'); line != "holding\n" {
		t.Fatalf("helper: %q %v", line, err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	r := newRunner(&messages{})
	r.limits.staleAfter = 2 * time.Second
	err = run(t.Context(), labConfig(), files(twoTables), r)
	wantError(t, err, "killed", "DROP TABLE "+lockTable+" SYNC")
	if n := count(t, admin, tables+"'migration_lock'"); n != 1 {
		t.Fatal("the program removed a lock that is not its own")
	}

	// After the lock is removed by hand, the half done migration is reported.
	exec1(t, admin, "DROP TABLE "+lockTable+" SYNC")
	_, err = migrate(t, files(twoTables))
	wantError(t, err, "0001_m.sql", "statement 1 of 2")
}

func TestRemovedLockStopsTheRun(t *testing.T) {
	admin := server(t)
	r := newRunner(&messages{})
	r.beforeStatement = func(_ migration, statement int) {
		if statement == 2 {
			exec1(t, admin, "DROP TABLE "+lockTable+" SYNC")
			exec1(t, admin, "CREATE TABLE "+lockTable+" (at DateTime64(3, 'UTC')) ENGINE = Memory COMMENT 'other'")
		}
	}
	err := run(t.Context(), labConfig(), files(twoTables), r)
	wantError(t, err, "statement 2", "taken by another run")
	if n := count(t, admin, tables+"'b'"); n != 0 {
		t.Error("the statement ran without the lock")
	}
	if n := count(t, admin, tables+"'migration_lock'"); n != 1 {
		t.Error("the lock of the other run was removed")
	}
}

// endless never finishes by itself.
const endless = "SELECT count() FROM system.numbers"

const runningEndless = "SELECT count() FROM system.processes WHERE startsWith(query, '" + endless + "')"

// expiring is a context whose deadline passes when the test says so.
type expiring struct {
	context.Context
	done chan struct{}
}

func (c expiring) Done() <-chan struct{} { return c.done }

func (c expiring) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// A cancel and a deadline interrupt the running statement. Both come only when
// the server shows the statement as running, however long it took to get there.
func TestCancelAndTimeLimit(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{{"canceled", context.Canceled}, {"time limit", context.DeadlineExceeded}} {
		t.Run(tc.name, func(t *testing.T) {
			admin := server(t)
			ctx, end := context.WithCancel(t.Context())
			defer end()
			if tc.want == context.DeadlineExceeded {
				done := make(chan struct{})
				ctx, end = expiring{t.Context(), done}, sync.OnceFunc(func() { close(done) })
				defer end()
			}
			r := newRunner(&messages{})
			// Far beyond the test: the server derives its own limit from it.
			r.limits.run = 10 * time.Minute
			// The lab account may not read system.numbers.
			cfg := Config{Addr: serverAddr, User: adminUser, Password: adminPassword}
			ended := make(chan error, 1)
			go func() { ended <- run(ctx, cfg, files(endless), r) }()

			poll := time.NewTicker(20 * time.Millisecond)
			defer poll.Stop()
			for count(t, admin, runningEndless) == 0 {
				select {
				case err := <-ended:
					t.Fatalf("the run ended before its statement was seen: %v", err)
				case <-poll.C:
				}
			}
			end()
			err := <-ended
			wantError(t, err, "statement 1 of 1")
			if !errors.Is(err, tc.want) {
				t.Errorf("want %v, got %v", tc.want, err)
			}
			// The server stops the query too. It needs a moment to see that the
			// client is gone; if it never does, the time limit of go test ends this.
			for count(t, admin, runningEndless) != 0 {
				<-poll.C
			}
			if n := count(t, admin, tables+"'migration_lock'"); n != 0 {
				t.Error("the lock is left")
			}
		})
	}
}

// limits.run bounds the whole run. It has passed before anything is done here,
// so the speed of the server does not matter.
func TestLimitOfTheRun(t *testing.T) {
	server(t)
	r := newRunner(&messages{})
	r.limits.run = time.Nanosecond
	if err := run(t.Context(), labConfig(), files(twoTables), r); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("want a deadline, got %v", err)
	}
}

func TestPasswordIsNotInErrors(t *testing.T) {
	server(t)
	// A server error that quotes the password.
	_, err := migrate(t, files("SELECT throwIf(1, '"+labPassword+"')"))
	wantError(t, err, "[hidden]", "statement 1 of 1")
	if strings.Contains(err.Error(), labPassword) {
		t.Errorf("the password is in %q", err)
	}

	cfg := labConfig()
	cfg.Password = "wrong-password-9Z"
	log := &messages{}
	err = run(t.Context(), cfg, files(twoTables), newRunner(log))
	wantError(t, err, "Authentication failed")
	if strings.Contains(err.Error()+log.all.String(), cfg.Password) {
		t.Errorf("the password is in %q %s", err, log.all.String())
	}
}
