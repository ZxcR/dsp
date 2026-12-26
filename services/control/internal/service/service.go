// Package service is the work of the program control: it opens its storages,
// sets the key of the administrator, serves the API, publishes the changes and
// writes the snapshots, and stops all of it.
package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/api"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/importer"
	"dsp-lab/services/control/internal/keys"
	"dsp-lab/services/control/internal/publish"
	"dsp-lab/services/control/internal/snapshot"
)

const (
	readHeaderTimeout = 5 * time.Second
	idleTimeout       = 2 * time.Minute
	// importIdleTimeout ends an import whose client sends no campaign for so long.
	importIdleTimeout = time.Minute
	maxHeaderBytes    = 16 << 10
	// retryEvery is how often the key of the administrator is tried again while
	// the database is down or not migrated.
	retryEvery = time.Second
	// minAdminKey keeps a guessable key out.
	minAdminKey = 32
	// snapshotRetry is the pause after a snapshot that failed.
	snapshotRetry = 5 * time.Second
	// poolCloseTimeout bounds the end of a stop.
	poolCloseTimeout = 2 * time.Second
)

var errCut = errors.New("requests in work were cut: they did not finish in time")

// Work is the work of control; now is the technical clock.
func Work(now func() time.Time) obs.Work {
	return func(ctx context.Context, app *obs.App) error { return run(ctx, app, now) }
}

func check(cfg *config.Config) error {
	c := cfg.Control
	switch {
	case c.HTTPAddr == "":
		return errors.New("control.http_addr is not set")
	case c.GRPCAddr == "":
		return errors.New("control.grpc_addr is not set")
	case c.MaxBodyBytes < 1 || c.MaxUploadBytes < 1:
		return errors.New("control.max_body_bytes and max_upload_bytes: want 1 or more")
	case c.PageSize < 1 || c.ImportBatch < 1:
		return errors.New("control.page_size and import_batch: want 1 or more")
	case cfg.Snapshot.FullIntervalS < 1 || cfg.Snapshot.HeartbeatMS < 1:
		return errors.New("snapshot.full_interval_s and heartbeat_ms: want 1 or more")
	// A stop must outlast a client that has gone silent.
	case time.Duration(c.DrainS)*time.Second <= api.IOTimeout:
		return fmt.Errorf("control.drain_s: want more than %d", api.IOTimeout/time.Second)
	}
	if key := cfg.Secrets.ControlAdminKey.Reveal(); key != "" && len(key) < minAdminKey {
		return fmt.Errorf("DSP_CONTROL_ADMIN_KEY: want at least %d characters", minAdminKey)
	}
	return nil
}

func run(ctx context.Context, app *obs.App, now func() time.Time) error {
	cfg := app.Config
	if err := check(cfg); err != nil {
		return err
	}
	exchanges, err := cfg.LoadExchanges()
	if err != nil {
		return fmt.Errorf("load exchanges: %w", err)
	}
	pool, err := db.Open(context.WithoutCancel(ctx), cfg.Postgres, cfg.Secrets.PostgresPassword)
	if err != nil {
		return err
	}
	defer closePool(pool, app.Log)

	var files blob.Store
	var snapshots snapshot.Store // nil without files
	if cfg.Files.Dir == "" {
		app.Log.Warn("files.dir is not set (DSP_FILES_DIR): lists of users are refused")
	} else {
		dir, err := blob.NewDir(cfg.Files.Dir)
		if err != nil {
			return fmt.Errorf("files.dir: %w", err)
		}
		defer func() {
			if err := dir.Close(); err != nil {
				app.Log.Warn("closing the file storage", "error", err.Error())
			}
		}()
		files, snapshots = dir, dir
	}
	admin := cfg.Secrets.ControlAdminKey.Reveal()
	if admin == "" {
		app.Log.Warn("DSP_CONTROL_ADMIN_KEY is not set: the administrator has no key")
	}

	var ready atomic.Bool
	handler := api.New(api.Options{
		Pool: pool, Files: files, Exchanges: exchanges,
		MaxBodyBytes: cfg.Control.MaxBodyBytes, MaxUploadBytes: cfg.Control.MaxUploadBytes,
		PageSize: cfg.Control.PageSize, Now: now, Ready: ready.Load, Errors: app.Errors, Metrics: app.Metrics,
	})
	publisher, err := newPublisher(app, pool, snapshots, now)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.WithoutCancel(ctx), "tcp", cfg.Control.HTTPAddr)
	if err != nil {
		return listenError(err)
	}
	app.Log.Info("listening", "http_addr", listener.Addr().String())

	imported, err := serveImport(ctx, app, pool, exchanges)
	if err != nil {
		return errors.Join(err, listener.Close())
	}

	// The database may be down: the program stays up and answers 503. It is
	// ready once the key is set, and stays so: a database that stops later is
	// the failure of a neighbour, which must not get the program restarted or
	// taken away (docs/decisions/022).
	keyCtx, stopKey := context.WithCancel(ctx)
	set := make(chan struct{})
	go func() {
		defer close(set)
		setAdmin(keyCtx, pool, admin, app, &ready)
	}()
	defer func() {
		stopKey()
		<-set
	}()

	if publisher != nil {
		publishCtx, stopPublishing := context.WithCancel(ctx)
		var publishing sync.WaitGroup
		publishing.Go(func() { publisher.Run(publishCtx) })
		defer func() {
			stopPublishing()
			publishing.Wait()
		}()
	}

	return serve(ctx, app.Log, newServer(handler, app.Errors), listener, imported,
		time.Duration(cfg.Control.DrainS)*time.Second)
}

// imports is the running server of ControlAdmin.
type imports struct {
	grpc   *grpc.Server
	served chan error // what Serve returned
}

// serveImport serves ControlAdmin on an address of its own: it has no keys and
// is not for the public.
func serveImport(ctx context.Context, app *obs.App, pool *pgxpool.Pool, exchanges []config.Exchange) (*imports, error) {
	cfg := app.Config.Control
	// All enabled exchanges trade in the currency of an advertiser (decision
	// 018, 5): any of them names it.
	var currency string
	for _, e := range exchanges {
		if e.Enabled {
			currency = e.Currency
		}
	}
	ids := make([]uint32, len(exchanges))
	for i, e := range exchanges {
		ids[i] = uint32(e.ID)
	}
	server, err := importer.New(importer.Options{
		Pool: pool, ExchangeIDs: ids, Currency: currency, Batch: cfg.ImportBatch,
		MaxTargetingBytes: cfg.MaxBodyBytes, IdleTimeout: importIdleTimeout, Errors: app.Errors,
	})
	if err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.WithoutCancel(ctx), "tcp", cfg.GRPCAddr)
	if err != nil {
		return nil, fmt.Errorf("cannot listen on control.grpc_addr: %w", listenReason(err))
	}
	app.Log.Info("listening for imports", "grpc_addr", listener.Addr().String())
	return startImports(server, listener, app.Errors), nil
}

func startImports(server dspv1.ControlAdminServer, listener net.Listener, errs *obs.Throttle) *imports {
	// Stop returns only after the handlers: none of them outlives the pool.
	i := &imports{
		grpc:   grpc.NewServer(grpc.WaitForHandlers(true), grpc.StreamInterceptor(recovering(errs))),
		served: make(chan error, 1),
	}
	dspv1.RegisterControlAdminServer(i.grpc, server)
	go func() { i.served <- i.grpc.Serve(listener) }()
	return i
}

// recovering answers a call whose handler panicked with Internal: without it
// the panic would end the program, and gRPC does not recover one itself.
func recovering(errs *obs.Throttle) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if recover() != nil {
				// Not the value of the panic: it may quote what the client sent.
				errs.Error("panic in the import", "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "cannot import")
			}
		}()
		return handler(srv, stream)
	}
}

// stop lets the imports in work finish until ctx is done, then cuts them: the
// batches they have committed stay, the one in work is rolled back.
func (i *imports) stop(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		i.grpc.GracefulStop()
	}()
	var failed error
	select {
	case <-done:
	case <-ctx.Done():
		i.grpc.Stop()
		<-done
		failed = errCut
	}
	// Stopped before Serve began is not a failure.
	if err := <-i.served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		failed = errors.Join(failed, err)
	}
	if failed != nil {
		return fmt.Errorf("stop the grpc server: %w", failed)
	}
	return nil
}

// newPublisher is nil without Kafka: the API works, the changes wait in outbox
// and, with no heartbeats, the bidders stop in time.
func newPublisher(app *obs.App, pool *pgxpool.Pool, files snapshot.Store, now func() time.Time) (
	*publish.Publisher, error,
) {
	cfg := app.Config
	if cfg.Kafka.Brokers == "" {
		app.Log.Warn("kafka.brokers is not set (DSP_KAFKA_BROKERS): changes are not published")
		return nil, nil
	}
	options := publish.Options{
		Connect: pool.Config().ConnConfig, Query: pool, Brokers: cfg.Kafka.Brokers,
		Heartbeat: time.Duration(cfg.Snapshot.HeartbeatMS) * time.Millisecond, Timing: publish.DefaultTiming(),
		Now: now, Log: app.Log, Errors: app.Errors, Metrics: app.Metrics,
	}
	if files == nil {
		app.Log.Warn("files.dir is not set (DSP_FILES_DIR): no snapshots are written")
	} else {
		business, err := bizclock.New(now, bizclock.Settings{
			EpochMS: cfg.Lab.EpochMS, StartedMS: cfg.Lab.StartedMS, TimeScale: cfg.Lab.TimeScale,
		})
		if err != nil {
			return nil, err
		}
		writer, err := snapshot.New(snapshot.Options{
			Pool: pool, Files: files, Brokers: cfg.Kafka.Brokers,
			Interval: time.Duration(cfg.Snapshot.FullIntervalS) * time.Second, Retry: snapshotRetry,
			Now: now, Business: business, Log: app.Log, Errors: app.Errors, Metrics: app.Metrics,
		})
		if err != nil {
			return nil, err
		}
		options.Lead = func(ctx context.Context, held publish.Held) { writer.Run(ctx, held) }
	}
	return publish.New(options)
}

// setAdmin tries until the database takes the key.
func setAdmin(ctx context.Context, pool *pgxpool.Pool, key string, app *obs.App, ready *atomic.Bool) {
	for {
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := keys.SetAdmin(attempt, pool, key)
		cancel()
		if err == nil {
			ready.Store(true)
			app.SetReady(true)
			app.Log.Info("the key of the administrator is in force")
			return
		}
		if ctx.Err() != nil {
			return
		}
		app.Errors.Error("cannot set the key of the administrator", "cause", db.Cause(err))
		wait := time.NewTimer(retryEvery)
		select {
		case <-ctx.Done():
			wait.Stop()
			return
		case <-wait.C:
		}
	}
}

func newServer(h http.Handler, errs *obs.Throttle) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		// For every request, also one that is refused without reading its body.
		// An upload moves it on itself.
		ReadTimeout:    api.IOTimeout,
		IdleTimeout:    idleTimeout,
		MaxHeaderBytes: maxHeaderBytes,
		ErrorLog:       log.New(serverErrors{errs}, "", 0),
	}
}

// serverErrors replaces what net/http would log: its texts may name the address
// of a client (I9).
type serverErrors struct{ errs *obs.Throttle }

func (e serverErrors) Write(p []byte) (int, error) {
	e.errs.Error("http server error")
	return len(p), nil
}

// serve answers on listener until ctx is canceled, then lets the requests and
// the imports in work finish and after grace cuts them, which is an error. The
// two servers stop at once and share the grace. A server that fails before
// that ends the other one, and the program with it.
func serve(ctx context.Context, logger *slog.Logger, server *http.Server, listener net.Listener, imported *imports,
	grace time.Duration,
) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		imported.grpc.Stop()
		return errors.Join(fmt.Errorf("http server: %w", err), <-imported.served, server.Close())
	case err := <-imported.served:
		imported.grpc.Stop() // the connections it has taken
		closed := server.Close()
		if httpErr := <-served; !errors.Is(httpErr, http.ErrServerClosed) {
			closed = errors.Join(closed, fmt.Errorf("http server: %w", httpErr))
		}
		return errors.Join(fmt.Errorf("grpc server: %w", err), closed)
	case <-ctx.Done():
	}
	logger.Info("draining")
	// ctx is canceled: the shutdown needs a context of its own.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), grace)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- imported.stop(shutdownCtx) }()
	var failed error
	if err := server.Shutdown(shutdownCtx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			err = errCut
		}
		failed = errors.Join(fmt.Errorf("stop the http server: %w", err), server.Close())
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		failed = errors.Join(failed, fmt.Errorf("http server: %w", err))
	}
	return errors.Join(failed, <-stopped)
}

// closePool waits for the pool no longer than poolCloseTimeout: with a database
// that hangs, pgx gives each connection 15 s to say goodbye, and the program is
// about to exit anyway.
func closePool(pool *pgxpool.Pool, logger *slog.Logger) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.Close()
	}()
	select {
	case <-done:
	case <-time.After(poolCloseTimeout):
		logger.Warn("the connections to the database did not close in time")
	}
}

// listenError drops the address, which the error of the net package quotes: a
// secret may have been put there by mistake.
func listenError(err error) error {
	return fmt.Errorf("cannot listen on control.http_addr: %w", listenReason(err))
}

func listenReason(err error) error {
	reason := errors.New("invalid address")
	for _, known := range []error{syscall.EADDRINUSE, syscall.EACCES, syscall.EADDRNOTAVAIL} {
		if errors.Is(err, known) {
			reason = known
		}
	}
	return reason
}
