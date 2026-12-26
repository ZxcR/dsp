package service

// The keys of ControlAdmin on a real PostgreSQL. The container ends itself even
// if the test process is killed.

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/pgmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/platform/obs/grpcobs"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/importer"
	"dsp-lab/services/control/internal/keys"
	"dsp-lab/services/control/migrations"
)

const (
	// The image of deploy/compose.
	image      = "postgres:16.16-alpine@sha256:e7642ac3e515e24afb33f63eb6a21f3326e4c0ae6110129f5ef206ee48502c93"
	dbPassword = "test-password-9Q"
)

var (
	serverAddr   string
	containerErr error
)

const (
	adminKey  = "admin-key-of-the-tests-0123456789abcdef"
	earlier   = "admin-key-of-an-earlier-start-0123456789"
	laterKey  = "admin-key-of-a-later-start-0123456789abc"
	nothingAt = "127.0.0.1:1"
)

func TestMain(m *testing.M) {
	flag.Parse()
	remove := func() {}
	if !testing.Short() {
		serverAddr, remove, containerErr = startPostgres()
	}
	code := m.Run()
	remove()
	if code == 0 {
		if err := goleak.Find(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

type safeLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *safeLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *safeLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// guarded is ControlAdmin as the program serves it, on a database of its own
// where the keys of an earlier start and then of the administrator were set.
type guarded struct {
	t    *testing.T
	pool *pgxpool.Pool
	logs *safeLog
	errs *obs.Throttle
	// Where the calls of its servers are counted.
	reg      *prometheus.Registry
	measured *grpcobs.Server
	client   dspv1.ControlAdminClient
}

func guard(t *testing.T) *guarded {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker; skipped by -short")
	}
	if containerErr != nil {
		t.Fatalf("this test needs a working Docker to start PostgreSQL (use -short to skip): %v", containerErr)
	}
	cfg := config.Postgres{Addr: serverAddr, User: "postgres", Database: "postgres"}
	root, err := db.Open(t.Context(), cfg, dbPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	cfg.Database = "access_" + strings.ToLower(rand.Text()[:8])
	if _, err := root.Exec(t.Context(), "CREATE DATABASE "+cfg.Database); err != nil {
		t.Fatal(err)
	}
	if err := pgmigrate.Run(t.Context(), cfg, dbPassword, migrations.Files, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	g := &guarded{t: t, logs: &safeLog{}}
	g.errs = obs.NewThrottle(slog.New(slog.NewJSONHandler(g.logs, nil)))
	if g.pool, err = db.Open(t.Context(), cfg, dbPassword); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.pool.Close)
	g.reg = prometheus.NewRegistry()
	if g.measured, err = grpcobs.NewServer(g.reg); err != nil {
		t.Fatal(err)
	}
	g.setAdmin(earlier)
	g.setAdmin(adminKey)
	g.client = g.serve(g.pool, true)
	return g
}

func (g *guarded) setAdmin(key string) {
	g.t.Helper()
	if err := keys.SetAdmin(g.t.Context(), g.pool, key); err != nil {
		g.t.Fatal(err)
	}
}

// serve starts a server that looks for keys in pool. It writes a campaign a
// batch, so that anything it takes is in the database at once.
func (g *guarded) serve(pool *pgxpool.Pool, ready bool) dspv1.ControlAdminClient {
	g.t.Helper()
	server, err := importer.New(importer.Options{
		Pool: g.pool, ExchangeIDs: []uint32{1}, Currency: "RUB", Batch: 1, MaxTargetingBytes: 65536,
		IdleTimeout: time.Minute, Errors: g.errs,
	})
	if err != nil {
		g.t.Fatal(err)
	}
	listener := listen(g.t)
	imported := startImports(server, listener, adminOnly(pool, func() bool { return ready }, g.errs), g.errs, g.measured)
	g.t.Cleanup(func() {
		imported.grpc.Stop()
		if err := <-imported.served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			g.t.Error(err)
		}
	})
	return dspv1.NewControlAdminClient(dial(g.t, listener.Addr().String()))
}

func dial(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// with puts the values of the header authorization on a call.
func with(ctx context.Context, header ...string) context.Context {
	for _, h := range header {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", h)
	}
	return ctx
}

func bearer(key string) string { return "Bearer " + key }

func aCampaign(id uint32) *dspv1.Campaign {
	return &dspv1.Campaign{
		Id: id, AdvertiserId: 1, Timezone: "UTC", Goal: dspv1.Goal_GOAL_CPM,
		GoalPriceMicros: 1000, MaxBidMicros: 1000, DailyBudgetMicros: 1_000_000, StartsMs: 1,
	}
}

func importAs(ctx context.Context, client dspv1.ControlAdminClient, ids ...uint32) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	stream, err := client.ImportCampaigns(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if stream.Send(aCampaign(id)) != nil { // the server has answered
			break
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

// answerToSilence is what a call gets that sends no campaign at all.
func answerToSilence(ctx context.Context, client dspv1.ControlAdminClient) error {
	ctx, cancel := context.WithTimeout(ctx, 2*checkTimeout)
	defer cancel()
	stream, err := client.ImportCampaigns(ctx)
	if err != nil {
		return err
	}
	return stream.RecvMsg(&dspv1.ImportSummary{})
}

// written counts all that an import writes.
func (g *guarded) written() (n [5]int) {
	g.t.Helper()
	if err := g.pool.QueryRow(g.t.Context(), `SELECT (SELECT count(*) FROM advertiser), (SELECT count(*) FROM campaign),
(SELECT count(*) FROM creative), (SELECT count(*) FROM outbox),
(SELECT count(*) FROM audit_log WHERE entity IN ('advertiser', 'campaign'))`).
		Scan(&n[0], &n[1], &n[2], &n[3], &n[4]); err != nil {
		g.t.Fatal(err)
	}
	return n
}

// refused checks that a call with these headers is answered code before it has
// sent anything, and that what it sends changes nothing.
func (g *guarded) refused(client dspv1.ControlAdminClient, code codes.Code, header ...string) {
	g.t.Helper()
	before := g.written()
	ctx := with(g.t.Context(), header...)
	// What is sent goes first: a server that lets it in writes it at once.
	for _, err := range []error{importAs(ctx, client, 100, 101, 102), answerToSilence(ctx, client)} {
		if status.Code(err) != code {
			g.t.Errorf("got %v, want %v", err, code)
			break
		}
		for _, key := range []string{adminKey, earlier, laterKey, "dsp_"} {
			if strings.Contains(err.Error(), key) {
				g.t.Error("the error quotes a key")
			}
		}
	}
	if after := g.written(); after != before {
		g.t.Errorf("written: %v, before %v", after, before)
	}
}

func TestImportNeedsTheKeyOfTheAdministrator(t *testing.T) {
	g := guard(t)
	// Lets the advertiser 1 exist, whose key is tried below.
	if err := importAs(with(t.Context(), bearer(adminKey)), g.client, 1); err != nil {
		t.Fatal(err)
	}
	theirs, _, err := keys.Create(t.Context(), g.pool, 1)
	if err != nil {
		t.Fatal(err)
	}
	gone, goneID, err := keys.Create(t.Context(), g.pool, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.Revoke(t.Context(), g.pool, goneID); err != nil {
		t.Fatal(err)
	}

	for name, c := range map[string]struct {
		header []string
		code   codes.Code
	}{
		"no key":          {nil, codes.Unauthenticated},
		"empty":           {[]string{""}, codes.Unauthenticated},
		"no scheme":       {[]string{adminKey}, codes.Unauthenticated},
		"other scheme":    {[]string{"Basic " + adminKey}, codes.Unauthenticated},
		"no key after":    {[]string{"Bearer "}, codes.Unauthenticated},
		"two headers":     {[]string{bearer(adminKey), bearer(adminKey)}, codes.Unauthenticated},
		"unknown":         {[]string{bearer("unknown-" + adminKey)}, codes.Unauthenticated},
		"revoked":         {[]string{bearer(earlier)}, codes.Unauthenticated},
		"revoked of them": {[]string{bearer(gone)}, codes.Unauthenticated},
		"advertiser":      {[]string{bearer(theirs)}, codes.PermissionDenied},
	} {
		t.Run(name, func(t *testing.T) {
			sub := *g
			sub.t = t
			sub.refused(g.client, c.code, c.header...)
		})
	}

	// The scheme in any case, as in the API.
	if err := importAs(with(t.Context(), "bearer "+adminKey), g.client, 2); err != nil {
		t.Error(err)
	}
	if s := g.logs.String(); strings.Contains(s, adminKey) || strings.Contains(s, theirs) {
		t.Error("a key in the log")
	}
}

// A revoked key opens no further call; the import it has begun goes to its end.
// A stand without a key of the administrator takes no import at all.
func TestRevokedKeyOfAnImport(t *testing.T) {
	g := guard(t)
	stream, err := g.client.ImportCampaigns(with(t.Context(), bearer(adminKey)))
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(aCampaign(1)); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(20 * time.Second)
	for g.written()[1] != 1 {
		select {
		case <-deadline:
			t.Fatal("the first batch is not written")
		case <-time.After(10 * time.Millisecond):
		}
	}
	g.setAdmin(laterKey)
	if err := stream.Send(aCampaign(2)); err != nil {
		t.Fatal(err)
	}
	if got, err := stream.CloseAndRecv(); err != nil || got.GetImported() != 2 {
		t.Fatal(got, err)
	}
	g.refused(g.client, codes.Unauthenticated, bearer(adminKey))
	if err := importAs(with(t.Context(), bearer(laterKey)), g.client, 3); err != nil {
		t.Error(err)
	}

	g.setAdmin("")
	for _, header := range []string{bearer(adminKey), bearer(laterKey), "Bearer "} {
		g.refused(g.client, codes.Unauthenticated, header)
	}
}

// Without an answer of the database nobody is let in, and soon.
func TestImportWhenTheKeyCannotBeChecked(t *testing.T) {
	g := guard(t)
	t.Run("starting", func(t *testing.T) {
		sub := *g
		sub.t = t
		// The key of an earlier start may still be in force in the database.
		sub.refused(sub.serve(g.pool, false), codes.Unavailable, bearer(adminKey))
	})
	t.Run("unreachable", func(t *testing.T) {
		sub := *g
		sub.t = t
		pool, err := pgxpool.New(t.Context(), "postgres://nobody@"+nothingAt+"/none")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		sub.refused(sub.serve(pool, true), codes.Unavailable, bearer(adminKey))
	})
	t.Run("no answer", func(t *testing.T) {
		tx, err := g.pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(t.Context(), "LOCK TABLE api_key IN ACCESS EXCLUSIVE MODE"); err != nil {
			t.Fatal(err)
		}
		begin := time.Now()
		err = answerToSilence(with(t.Context(), bearer(adminKey)), g.client)
		if took := time.Since(begin); status.Code(err) != codes.Unavailable || took > 2*checkTimeout {
			t.Errorf("%v after %v", err, took)
		}
	})
	// Last: the database of g has no keys after it.
	t.Run("another failure", func(t *testing.T) {
		if _, err := g.pool.Exec(t.Context(), "ALTER TABLE api_key RENAME TO api_key_gone"); err != nil {
			t.Fatal(err)
		}
		sub := *g
		sub.t = t
		sub.refused(g.client, codes.Internal, bearer(adminKey))
	})
	if s := g.logs.String(); !strings.Contains(s, "cannot check the key") || strings.Contains(s, adminKey) {
		t.Errorf("log: %s", s)
	}
}

// Every method is closed, also a unary one, which ControlAdmin does not have
// yet, and a panic of the check fails its call only.
func TestEveryMethodPassesTheCheck(t *testing.T) {
	refuse := func(context.Context) error { return status.Error(codes.Unauthenticated, "no") }
	broken := func(context.Context) error { panic("secret of the client") }
	for name, c := range map[string]struct {
		may          access
		unary, watch codes.Code
	}{
		"refused": {refuse, codes.Unauthenticated, codes.Unauthenticated},
		"let in":  {open, codes.OK, codes.OK},
		"panic":   {broken, codes.Internal, codes.Internal},
	} {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			metrics, err := grpcobs.NewServer(reg)
			if err != nil {
				t.Fatal(err)
			}
			server := newGRPC(c.may, discarded(), metrics)
			healthpb.RegisterHealthServer(server, health.NewServer())
			listener := listen(t)
			done := make(chan error, 1)
			go func() { done <- server.Serve(listener) }()
			defer func() {
				server.Stop()
				if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					t.Error(err)
				}
			}()
			client := healthpb.NewHealthClient(dial(t, listener.Addr().String()))
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); status.Code(err) != c.unary {
				t.Errorf("unary: %v", err)
			}
			watch, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := watch.Recv(); status.Code(err) != c.watch {
				t.Errorf("stream: %v", err)
			}
			// The watch of a call let in lasts until the server stops.
			server.Stop()
			checked, watched := "/grpc.health.v1.Health/Check", "/grpc.health.v1.Health/Watch"
			ended := c.watch
			if ended == codes.OK {
				ended = codes.Canceled
			}
			wantCalls(t, reg, map[string]float64{checked + " " + c.unary.String(): 1, watched + " " + ended.String(): 1})
		})
	}
}

// wantCalls checks what the metrics of gRPC say: the calls by method and code,
// and one observation of the time for each call.
func wantCalls(t *testing.T, reg *prometheus.Registry, want map[string]float64) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	handled, times, wantTimes := map[string]float64{}, map[string]uint64{}, map[string]uint64{}
	for call, n := range want {
		method, _, _ := strings.Cut(call, " ")
		wantTimes[method] += uint64(n)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			switch f.GetName() {
			case "grpc_server_handled_total":
				handled[labels["method"]+" "+labels["code"]] = m.GetCounter().GetValue()
			case "grpc_server_handling_seconds":
				times[labels["method"]] = m.GetHistogram().GetSampleCount()
			}
		}
	}
	if !maps.Equal(handled, want) || !maps.Equal(times, wantTimes) {
		t.Errorf("calls %v, observations %v, want %v", handled, times, want)
	}
}

// The calls of an import are counted as they are answered: the refused and the
// panicked ones too, each with one observation of its time.
func TestImportsAreMeasured(t *testing.T) {
	g := guard(t)
	// Lets the advertiser 1 exist, whose key is tried below.
	if err := importAs(with(t.Context(), bearer(adminKey)), g.client, 1); err != nil {
		t.Fatal(err)
	}
	theirs, _, err := keys.Create(t.Context(), g.pool, 1)
	if err != nil {
		t.Fatal(err)
	}
	const method = "/dsp.v1.ControlAdmin/ImportCampaigns"
	for name, c := range map[string]struct {
		header []string
		panics bool
		code   codes.Code
	}{
		"success":    {[]string{bearer(adminKey)}, false, codes.OK},
		"no key":     {nil, false, codes.Unauthenticated},
		"advertiser": {[]string{bearer(theirs)}, false, codes.PermissionDenied},
		"panic":      {[]string{bearer(adminKey)}, true, codes.Internal},
	} {
		t.Run(name, func(t *testing.T) {
			sub := *g
			sub.t, sub.reg = t, prometheus.NewRegistry()
			var err error
			if sub.measured, err = grpcobs.NewServer(sub.reg); err != nil {
				t.Fatal(err)
			}
			var client dspv1.ControlAdminClient
			if c.panics {
				listener := listen(t)
				imported := startImports(panicking{}, listener,
					adminOnly(sub.pool, func() bool { return true }, sub.errs), sub.errs, sub.measured)
				t.Cleanup(imported.grpc.Stop)
				client = dspv1.NewControlAdminClient(dial(t, listener.Addr().String()))
			} else {
				client = sub.serve(sub.pool, true)
			}
			if err := importAs(with(t.Context(), c.header...), client, 2); status.Code(err) != c.code {
				t.Fatalf("got %v, want %v", err, c.code)
			}
			wantCalls(t, sub.reg, map[string]float64{method + " " + c.code.String(): 1})
		})
	}
}

// The server of imports of the program counts into the metrics of the program.
func TestImportsAreMeasuredByTheProgram(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://nobody@"+nothingAt+"/none")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	logs := &safeLog{}
	app := &obs.App{
		Log: slog.New(slog.NewJSONHandler(logs, nil)), Metrics: prometheus.NewRegistry(),
		Config: &config.Config{}, Errors: discarded(),
	}
	app.Config.Control.GRPCAddr = "127.0.0.1:0"
	app.Config.Control.ImportBatch = 1
	app.Config.Control.MaxBodyBytes = 65536
	exchanges := []config.Exchange{{ID: 1, Currency: "RUB", Enabled: true}}
	imported, err := serveImport(t.Context(), app, pool, exchanges, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(imported.grpc.Stop)
	var line struct {
		Addr string `json:"grpc_addr"`
	}
	if err := json.Unmarshal([]byte(logs.String()), &line); err != nil {
		t.Fatal(err)
	}
	client := dspv1.NewControlAdminClient(dial(t, line.Addr))
	if err := answerToSilence(t.Context(), client); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	wantCalls(t, app.Metrics, map[string]float64{"/dsp.v1.ControlAdmin/ImportCampaigns Unauthenticated": 1})
}

func startPostgres() (addr string, remove func(), err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	name := "dsp-lab-test-control-grpc-" + strings.ToLower(rand.Text()[:8])
	docker := func(args ...string) (string, error) {
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("docker %s: %w: %s", args[0], err, out)
		}
		return strings.TrimSpace(string(out)), nil
	}
	remove = func() {
		out, err := exec.Command("docker", "rm", "-f", "-v", name).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			fmt.Fprintf(os.Stderr, "remove %s: %v: %s\n", name, err, out)
		}
	}
	if _, err := docker("run", "-d", "--rm", "--init", "--name", name, "--memory", "256m",
		"-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD="+dbPassword,
		"--entrypoint", "timeout", image, "-s", "KILL", "300",
		"docker-entrypoint.sh", "postgres", "-c", "fsync=off"); err != nil {
		return "", remove, err
	}
	// The first server of the image only initializes the data and listens on a
	// socket; the second one listens on TCP.
	for {
		if _, err := docker("exec", name, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres"); err == nil {
			break
		}
		wait := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			return "", remove, errors.New("PostgreSQL did not start")
		case <-wait.C:
		}
	}
	out, err := docker("port", name, "5432/tcp")
	if err != nil {
		return "", remove, err
	}
	addr, _, _ = strings.Cut(out, "\n")
	return addr, remove, nil
}
