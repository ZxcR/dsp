package api_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/pgmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/keys"
	"dsp-lab/services/control/internal/service"
	"dsp-lab/services/control/migrations"
)

// upload is a request whose body the test writes.
type upload struct {
	cancel context.CancelFunc
	done   chan reply
}

func newUpload(t *testing.T, s *stand, path, key string, body io.Reader) *upload {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, "POST", s.url+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	u := &upload{cancel: cancel, done: make(chan reply, 1)}
	go func() {
		res, err := s.client.Do(req)
		if err != nil {
			u.done <- reply{}
			return
		}
		data, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		u.done <- reply{res.StatusCode, res.Header, string(data)}
	}()
	return u
}

// abort breaks the request from the side of the client.
func (u *upload) abort(w *io.PipeWriter) {
	u.cancel()
	_ = w.CloseWithError(context.Canceled)
	<-u.done
}

// program is control as obs runs it.
type program struct {
	t          *testing.T
	api, admin string
	logs       *logBuffer
	stop       context.CancelFunc
	done       chan error
}

func environment(cfg config.Postgres, dir, key string) []string {
	return []string{
		"DSP_CONFIG_DIR=../../../../configs",
		"DSP_CONTROL_HTTP_ADDR=127.0.0.1:0", "DSP_CONTROL_GRPC_ADDR=127.0.0.1:0",
		"DSP_CONTROL_ADMIN_ADDR=127.0.0.1:0",
		"DSP_FILES_DIR=" + dir, "DSP_CONTROL_ADMIN_KEY=" + key,
		"DSP_POSTGRES_ADDR=" + cfg.Addr, "DSP_POSTGRES_USER=" + cfg.User,
		"DSP_POSTGRES_DATABASE=" + cfg.Database, "DSP_POSTGRES_PASSWORD=" + dbPassword,
	}
}

func startProgram(t *testing.T, environ []string) *program {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	p := &program{t: t, logs: &logBuffer{}, stop: stop, done: make(chan error, 1)}
	go func() { p.done <- obs.RunWith(ctx, "control", environ, p.logs, service.Work(time.Now)) }()
	t.Cleanup(func() {
		stop()
		if err := <-p.done; err != nil {
			t.Errorf("control: %v", err)
		}
		p.done <- nil
	})
	p.api = "http://" + p.logged("listening", "http_addr")
	p.admin = "http://" + p.logged("started", "admin_addr")
	return p
}

// wait asks until is true: there is no event to wait for.
func wait(t *testing.T, what string, until func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for !until() {
		pause := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Fatalf("no %s", what)
		case <-pause.C:
		}
	}
}

func (p *program) logged(message, field string) (value string) {
	p.t.Helper()
	wait(p.t, "log line "+message, func() bool {
		for line := range bytes.Lines([]byte(p.logs.String())) {
			var v map[string]any
			if json.Unmarshal(line, &v) == nil && v["msg"] == message {
				value, _ = v[field].(string)
				return true
			}
		}
		return false
	})
	return value
}

func status(t *testing.T, client *http.Client, url, key string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "GET", url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode
}

func client(t *testing.T) *http.Client {
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}

// Without its database the program lives, is healthy, is not ready and answers
// 503.
func TestDatabaseDown(t *testing.T) {
	down := config.Postgres{Addr: "127.0.0.1:1", User: "u", Database: "d"}
	p := startProgram(t, environment(down, t.TempDir(), adminKey))
	c := client(t)
	wait(t, "attempt to set the key", func() bool { return strings.Contains(p.logs.String(), "database unreachable") })
	if got := status(t, c, p.admin+"/healthz", ""); got != 200 {
		t.Errorf("/healthz %d", got)
	}
	if got := status(t, c, p.admin+"/readyz", ""); got != 503 {
		t.Errorf("/readyz %d", got)
	}
	if got := status(t, c, p.api+"/v1/campaigns", adminKey); got != 503 {
		t.Errorf("API %d", got)
	}
	if strings.Contains(p.logs.String(), adminKey) || strings.Contains(p.logs.String(), dbPassword) {
		t.Error("a secret in the log")
	}
}

// The program is ready once the key of the administrator is in its database: a
// database without migrations does not take it.
func TestReadyAfterTheMigrations(t *testing.T) {
	needDatabase(t)
	cfg := emptyDatabase(t)
	p := startProgram(t, environment(cfg, t.TempDir(), adminKey))
	c := client(t)
	wait(t, "attempt to set the key", func() bool {
		return strings.Contains(p.logs.String(), "cannot set the key of the administrator")
	})
	if got := status(t, c, p.admin+"/readyz", ""); got != 503 {
		t.Errorf("/readyz before the migrations: %d", got)
	}
	if err := pgmigrate.Run(t.Context(), cfg, dbPassword, migrations.Files, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	wait(t, "readiness", func() bool { return status(t, c, p.admin+"/readyz", "") == 200 })
	if got := status(t, c, p.api+"/v1/campaigns", adminKey); got != 200 {
		t.Errorf("API %d", got)
	}
}

// A database that stops after the start is a failure of a neighbour (TZ 3.2,
// 7): the program stays ready, so that nothing restarts it or takes it away, and
// answers 503 request by request until the database is back.
func TestStaysReadyWithoutItsDatabase(t *testing.T) {
	s := newStand(t)
	p := startProgram(t, environment(s.cfg, t.TempDir(), adminKey))
	c := client(t)
	wait(t, "readiness", func() bool { return status(t, c, p.admin+"/readyz", "") == 200 })
	allow := allowing(t, s.cfg)
	allow(false)
	wait(t, "503 of the API", func() bool { return status(t, c, p.api+"/v1/campaigns", adminKey) == 503 })
	for _, path := range []string{"/readyz", "/healthz"} {
		if got := status(t, c, p.admin+path, ""); got != 200 {
			t.Errorf("%s without the database: %d", path, got)
		}
	}
	allow(true)
	wait(t, "the database again", func() bool { return status(t, c, p.api+"/v1/campaigns", adminKey) == 200 })
}

// A new key of the administrator revokes the earlier one, an absent one leaves
// none; the keys of advertisers stay.
func TestAdminKeyOfTheProgram(t *testing.T) {
	s := newStand(t)
	owner, _ := s.key(s.advertiser("UTC").ID)
	c := client(t)
	const second = "another-key-of-the-administrator-000000"
	for _, run := range []struct {
		configured    string
		first, second int
	}{{second, 401, 200}, {adminKey, 200, 401}, {"", 401, 401}} {
		p := startProgram(t, environment(s.cfg, t.TempDir(), run.configured))
		p.logged("the key of the administrator is in force", "msg")
		for key, want := range map[string]int{adminKey: run.first, second: run.second, owner: 200} {
			if got := status(t, c, p.api+"/v1/campaigns", key); got != want {
				t.Errorf("configured %.5q, key %.5q: %d, want %d", run.configured, key, got, want)
			}
		}
		p.stop()
		if err := <-p.done; err != nil {
			t.Fatal(err)
		}
		p.done <- nil
	}
	if n := s.count("SELECT count(*) FROM api_key WHERE role = 'admin'"); n != 2 {
		t.Errorf("%d keys of the administrator", n)
	}
	if n := s.count("SELECT count(*) FROM api_key WHERE key_sha256 = $1", keys.Hash(second)); n != 1 {
		t.Errorf("%d rows with the hash", n)
	}
}

// Until the program has set its key, the one of an earlier start is still in
// force in the database: neither the API nor the import takes it.
func TestEarlierKeyWhileTheProgramStarts(t *testing.T) {
	s := newStand(t) // adminKey is in force
	const second = "another-key-of-the-administrator-000000"
	// The program waits for the lock of keys.SetAdmin.
	const adminLock int64 = 0x6473706b6579
	conn, err := s.pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(t.Context(), "SELECT pg_advisory_lock($1)", adminLock); err != nil {
		t.Fatal(err)
	}
	p := startProgram(t, environment(s.cfg, t.TempDir(), second))
	c := client(t)
	dialed, err := grpc.NewClient(p.logged("listening for imports", "grpc_addr"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dialed.Close() }()
	answers := func(key string, http int, code codes.Code) {
		t.Helper()
		if got := status(t, c, p.api+"/v1/campaigns", key); got != http {
			t.Errorf("API, key %.5q: %d, want %d", key, got, http)
		}
		stream, err := dspv1.NewControlAdminClient(dialed).ImportCampaigns(
			metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+key))
		if err == nil {
			_, err = stream.CloseAndRecv()
		}
		if grpcstatus.Code(err) != code {
			t.Errorf("import, key %.5q: %v, want %v", key, err, code)
		}
	}
	answers(adminKey, 503, codes.Unavailable)
	if _, err := conn.Exec(t.Context(), "SELECT pg_advisory_unlock($1)", adminLock); err != nil {
		t.Fatal(err)
	}
	p.logged("the key of the administrator is in force", "msg")
	answers(adminKey, 401, codes.Unauthenticated)
	answers(second, 200, codes.OK)
}

// SIGTERM, which cancels the context of obs, lets a request in work finish.
func TestStopFinishesTheRequests(t *testing.T) {
	s := newStand(t)
	p := startProgram(t, environment(s.cfg, s.filesDir, adminKey))
	p.logged("the key of the administrator is in force", "msg")
	s.url, s.client = p.api, client(t)
	body, writer := io.Pipe()
	u := newUpload(t, s, "/v1/segments/upload", adminKey, body)
	defer u.cancel()
	user := strings.Repeat("b", 32)
	if _, err := io.WriteString(writer, user+",1\n"); err != nil {
		t.Fatal(err)
	}
	// The request is in work once its temporary file is there.
	wait(t, "file of the upload", func() bool { return len(s.fileList()) == 1 })

	p.stop()
	p.logged("draining", "msg")
	if _, err := io.WriteString(writer, user+",2\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	got := <-u.done
	if got.status != 201 {
		t.Fatalf("%d %s", got.status, got.body)
	}
	if err := <-p.done; err != nil {
		t.Fatal(err)
	}
	p.done <- nil
	if n := s.count("SELECT count(*) FROM segment_upload"); n != 1 {
		t.Errorf("%d records", n)
	}
}

// send opens a connection, writes a request as far as its headers and keeps
// silent.
func send(t *testing.T, p *program, line, key string, length int) net.Conn {
	t.Helper()
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(p.api, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	auth := ""
	if key != "" {
		auth = "Authorization: Bearer " + key + "\r\n"
	}
	if _, err := fmt.Fprintf(conn, "%s HTTP/1.1\r\nHost: x\r\n%sIf-Match: 1\r\nContent-Length: %d\r\n\r\n",
		line, auth, length); err != nil {
		t.Fatal(err)
	}
	return conn
}

// A client that announces a body and sends none is let go in time, with a key or
// without, and does not fail the stop. It takes the 10 s of api.IOTimeout.
func TestSilentBody(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	p := startProgram(t, environment(s.cfg, s.filesDir, adminKey))
	p.logged("the key of the administrator is in force", "msg")
	pause := "POST " + campaignPath(c.ID) + "/pause"
	conns := map[string]net.Conn{
		"no key":          send(t, p, "POST /v1/campaigns", "", 100),
		"unknown key":     send(t, p, "POST /v1/campaigns", "dsp_unknown", 100),
		"no such path":    send(t, p, "POST /nothing", "", 100),
		"no such method":  send(t, p, "DELETE /v1/campaigns", "", 100),
		"body not read":   send(t, p, pause, adminKey, 100),
		"body of JSON":    send(t, p, "POST /v1/campaigns", adminKey, 100),
		"body of a list":  send(t, p, "POST /v1/segments/upload", adminKey, 100),
		"a large one too": send(t, p, "POST /v1/campaigns", "", 10<<20),
	}
	wait(t, "file of the upload", func() bool { return len(s.fileList()) == 1 })

	p.stop()
	select {
	case err := <-p.done:
		p.done <- nil
		if err != nil {
			t.Fatalf("the stop failed: %v", err)
		}
	case <-time.After(18 * time.Second): // below control.drain_s
		t.Fatal("the stop hangs")
	}
	for name, conn := range conns {
		if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, conn); errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("%s: the connection is still open", name)
		}
	}
	if got := s.fileList(); len(got) != 0 {
		t.Errorf("files left: %v", got)
	}
}

// The deadline of the database starts when the body has arrived: a slow client
// does not shorten it. It takes 12 s.
func TestSlowBodyAndSlowDatabase(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	s.exec(`CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(6); RETURN NEW; END $$`)
	s.exec("CREATE TRIGGER slow BEFORE INSERT ON campaign FOR EACH ROW EXECUTE FUNCTION slow()")
	body, writer := io.Pipe()
	u := newUpload(t, s, "/v1/campaigns", adminKey, body)
	defer u.cancel()
	// The client is the slow one: there is no event to wait for.
	<-time.After(6 * time.Second)
	if _, err := io.WriteString(writer, campaignJSON(adv.ID)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if got := <-u.done; got.status != 201 {
		t.Errorf("%d %s", got.status, got.body)
	}
}

func TestKeyCommand(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	environ := environment(s.cfg, s.filesDir, adminKey)
	run := func(args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		code := service.Command(t.Context(), args, environ, &out, &errOut)
		return code, out.String(), errOut.String()
	}
	id := strconv.Itoa(int(adv.ID))
	c := client(t)
	create := func() string {
		code, out, errOut := run("create", "--advertiser", id)
		key := strings.TrimSuffix(out, "\n")
		if code != 0 || len(key) < 32 || strings.Contains(key, "\n") || strings.Contains(errOut, key) {
			t.Fatal(code, out, errOut)
		}
		return key
	}
	first, second := create(), create()
	if first == second {
		t.Fatal("the same key twice")
	}
	if s.count("SELECT count(*) FROM api_key WHERE key_sha256 = $1 AND role = 'advertiser'", keys.Hash(first)) != 1 {
		t.Error("no hash of the key")
	}
	var number int
	if err := s.pool.QueryRow(t.Context(), "SELECT id FROM api_key WHERE key_sha256 = $1", keys.Hash(first)).
		Scan(&number); err != nil {
		t.Fatal(err)
	}
	if code, _, errOut := run("revoke", "--id", strconv.Itoa(number)); code != 0 {
		t.Fatal(errOut)
	}
	if a, b := status(t, c, s.url+"/v1/campaigns", first), status(t, c, s.url+"/v1/campaigns", second); a != 401 || b != 200 {
		t.Fatal(a, b)
	}
	if code, _, errOut := run("revoke", "--id", strconv.Itoa(number)); code != 1 || !strings.Contains(errOut, "no such key") {
		t.Error("revoked twice:", code, errOut)
	}
	third := create()
	if code, _, errOut := run("revoke", "--advertiser", id); code != 0 {
		t.Fatal(errOut)
	}
	for _, key := range []string{second, third} {
		if got := status(t, c, s.url+"/v1/campaigns", key); got != 401 {
			t.Error(got)
		}
	}
	if got := status(t, c, s.url+"/v1/campaigns", adminKey); got != 200 {
		t.Error("the administrator lost its key", got)
	}
	if code, out, errOut := run("create", "--advertiser", "999"); code != 1 || out != "" || !strings.Contains(errOut, "no such advertiser") {
		t.Error(code, out, errOut)
	}
	if n := s.count("SELECT count(*) FROM audit_log WHERE entity = 'api_key' AND (before IS NOT NULL OR after IS NOT NULL)"); n != 0 {
		t.Error("the audit of keys holds data")
	}
	for _, args := range [][]string{
		{}, {"list"}, {"create"}, {"create", "--advertiser", "0"}, {"create", "--advertiser", "x"},
		{"create", "--id", "1"}, {"create", "--advertiser", "1", "more"}, {"revoke"},
		{"revoke", "--id", "1", "--advertiser", "1"}, {"revoke", "--id", "-1"},
	} {
		if code, out, errOut := run(args...); code != 2 || out != "" || !strings.Contains(errOut, "usage") {
			t.Errorf("%q: %d %s", args, code, errOut)
		}
	}
}
