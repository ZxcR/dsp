package chmigrate

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// The lock is a table. CREATE TABLE without IF NOT EXISTS is atomic in
// ClickHouse, so one run gets it. The comment of the table names the holder, and
// the holder inserts rows as heartbeats. A run killed with kill -9 leaves the
// table: its silence shows that it is dead. The lock is never taken over by the
// program, because a silent holder might only be frozen.
const (
	lockTable = "truth.migration_lock"

	codeTableExists  = 57
	codeUnknownTable = 60

	releaseTimeout = 10 * time.Second
)

var errNoLock = errors.New("there is no lock")

type lock struct {
	r     *runner
	owner string
	stop  context.CancelFunc
	done  chan struct{}
}

func isCode(err error, code int32) bool {
	var exception *clickhouse.Exception
	return errors.As(err, &exception) && exception.Code == code
}

// lock waits for the lock no longer than limits.lockWait.
func (r *runner) lock(ctx context.Context) (*lock, error) {
	ctx, cancel := context.WithTimeout(ctx, r.limits.lockWait)
	defer cancel()
	owner := rand.Text() // letters and digits, safe inside quotes
	ticker := time.NewTicker(r.limits.lockPoll)
	defer ticker.Stop()
	waiting := false
	// The error of the last query stays: it may not be about the deadline at all.
	gaveUp := func(err, reason error) error { // reason is never nil
		return fmt.Errorf("gave up waiting for the lock %s, another lab migrate is still running: %w",
			lockTable, errors.Join(err, reason))
	}
	for {
		err := r.conn.Exec(ctx, "CREATE TABLE "+lockTable+
			" (at DateTime64(3, 'UTC')) ENGINE = Memory COMMENT '"+owner+"'")
		switch {
		case err == nil:
			return r.hold(ctx, owner), nil
		case !isCode(err, codeTableExists):
			// The answer may be lost after the server has made the table.
			(&lock{r: r, owner: owner, stop: func() {}, done: closed()}).release(ctx)
			reason := r.ended(ctx, err)
			if waiting && reason != nil {
				return nil, gaveUp(err, reason)
			}
			return nil, fmt.Errorf("take the lock %s: %w", lockTable, errors.Join(err, reason))
		}
		holder, silence, err := r.holder(ctx)
		switch {
		case errors.Is(err, errNoLock):
			// Released between the two queries: try again on the next tick.
		case err != nil:
			reason := r.ended(ctx, err)
			if waiting && reason != nil {
				return nil, gaveUp(err, reason)
			}
			return nil, errors.Join(err, reason)
		case silence > r.limits.staleAfter:
			return nil, fmt.Errorf("the lock %s is left by a run that has given no sign of life for %s: "+
				"it was probably killed. Make sure no lab migrate is running, remove the lock with: "+
				"DROP TABLE %s SYNC, and run lab migrate again", lockTable, silence, lockTable)
		case !waiting:
			waiting = true
			r.log.Info("waiting for the lock held by another lab migrate", "holder", holder)
		}
		select {
		case <-ctx.Done():
			return nil, gaveUp(nil, ctx.Err())
		case <-ticker.C:
		}
	}
}

// holder returns who holds the lock and for how long it has been silent, both by
// the clock of the server.
func (r *runner) holder(ctx context.Context) (string, time.Duration, error) {
	var (
		owner   string
		seconds int64
	)
	rows, err := r.conn.Query(ctx, `SELECT comment, toInt64(dateDiff('second',
    greatest(toDateTime64(metadata_modification_time, 3), (SELECT max(at) FROM `+lockTable+`)), now64(3)))
FROM system.tables WHERE database = 'truth' AND name = 'migration_lock'`)
	if err != nil {
		if isCode(err, codeUnknownTable) {
			return "", 0, errNoLock
		}
		return "", 0, fmt.Errorf("read the lock: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			if isCode(err, codeUnknownTable) {
				return "", 0, errNoLock
			}
			return "", 0, fmt.Errorf("read the lock: %w", err)
		}
		return "", 0, errNoLock
	}
	if err := rows.Scan(&owner, &seconds); err != nil {
		return "", 0, fmt.Errorf("read the lock: %w", err)
	}
	return owner, time.Duration(seconds) * time.Second, nil
}

// hold starts the heartbeat of a lock just taken. release stops it.
func (r *runner) hold(ctx context.Context, owner string) *lock {
	// The heartbeat lives as long as the run, not as long as the wait for the lock.
	beat, stop := context.WithCancel(context.WithoutCancel(ctx))
	l := &lock{r: r, owner: owner, stop: stop, done: make(chan struct{})}
	go func() {
		defer close(l.done)
		ticker := time.NewTicker(r.limits.heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-beat.Done():
				return
			case <-ticker.C:
			}
			ctx, cancel := context.WithTimeout(beat, releaseTimeout)
			err := r.conn.Exec(ctx, "INSERT INTO "+lockTable+" SELECT now64(3, 'UTC')")
			cancel()
			if err != nil && beat.Err() == nil {
				r.log.Warn("the heartbeat of the migration lock failed", "code", errorCode(err))
			}
		}
	}()
	return l
}

// errorCode is the ClickHouse code of err, or 0: the text of err is not logged.
func errorCode(err error) int32 {
	var exception *clickhouse.Exception
	if errors.As(err, &exception) {
		return exception.Code
	}
	return 0
}

// check fails if the lock was removed or taken by another run.
func (l *lock) check(ctx context.Context) error {
	holder, _, err := l.r.holder(ctx)
	if err != nil {
		return fmt.Errorf("check the lock %s: %w", lockTable, errors.Join(err, l.r.ended(ctx, err)))
	}
	if holder != l.owner {
		return fmt.Errorf("the lock %s was taken by another run", lockTable)
	}
	return nil
}

func closed() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

// release drops the lock, also when ctx is already canceled.
func (l *lock) release(ctx context.Context) {
	l.stop()
	<-l.done
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	switch err := l.check(ctx); {
	case errors.Is(err, errNoLock):
		return
	case err != nil:
		l.r.log.Warn("the migration lock is left alone: it is not ours or cannot be read", "code", errorCode(err))
		return
	}
	if err := l.r.conn.Exec(ctx, "DROP TABLE "+lockTable+" SYNC"); err != nil {
		l.r.log.Warn("cannot remove the migration lock, remove it by hand: DROP TABLE "+lockTable+" SYNC",
			"code", errorCode(err))
	}
}
