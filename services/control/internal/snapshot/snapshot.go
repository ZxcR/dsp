// Package snapshot writes the full snapshot of the campaigns (TZ 6.2) in the
// layout of docs/decisions/012-snapshot-files.md. Only the leader of the
// publisher writes.
package snapshot

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/platform/blob"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
)

const (
	pointerKey = "snapshots/current.json"
	prefix     = "snapshots/"
	kept       = 10
	// ahead is how far in business time a campaign may start to be included.
	ahead = 24 * time.Hour
	// Deadline of one snapshot.
	writeTimeout = time.Minute
	// How often it is asked whether the changes of the snapshot are published.
	publishedPoll = 50 * time.Millisecond
	// A temporary file of a running Put is locked whatever its age.
	tempAge = time.Minute
)

var fileForm = regexp.MustCompile(`^snapshots/([1-9][0-9]*)\.pb\.zst$`)

// Store is the file storage of the snapshots.
type Store interface {
	blob.Store
	RemoveTemp(ctx context.Context, olderThan time.Duration) (int, error)
}

// Options of a Writer.
type Options struct {
	Pool     *pgxpool.Pool
	Files    Store
	Brokers  string
	Interval time.Duration // snapshot.full_interval_s
	Retry    time.Duration // pause after a failure
	Now      func() time.Time
	Business *bizclock.Clock
	Log      *slog.Logger
	Errors   *obs.Throttle
	Metrics  prometheus.Registerer
	// AfterRead is called once the database is read, before the files are
	// written. Nil outside tests.
	AfterRead func()
}

// Writer builds and writes snapshots.
type Writer struct {
	Options

	seconds, size, campaigns, version prometheus.Gauge
}

// New checks the options and registers the metrics.
func New(o Options) (*Writer, error) {
	if o.Pool == nil || o.Files == nil || o.Now == nil || o.Business == nil || o.Log == nil ||
		o.Errors == nil || o.Metrics == nil || o.Interval <= 0 || o.Retry <= 0 {
		return nil, errors.New("snapshot: an option is not set")
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
	}
	w := &Writer{
		Options:   o,
		seconds:   gauge("control_snapshot_build_seconds", "Time it took to build and write the last snapshot."),
		size:      gauge("control_snapshot_bytes", "Size of the file of the last snapshot."),
		campaigns: gauge("control_snapshot_campaigns", "Campaigns in the last snapshot."),
		version:   gauge("control_snapshot_version", "Version of the last snapshot written by this instance."),
	}
	for _, c := range []prometheus.Collector{w.seconds, w.size, w.campaigns, w.version} {
		if err := o.Metrics.Register(c); err != nil {
			return nil, fmt.Errorf("snapshot: metrics: %w", err)
		}
	}
	return w, nil
}

// Run writes a snapshot at once and then each Interval, until ctx is done. held
// tells whether this instance may still write.
func (w *Writer) Run(ctx context.Context, held func(context.Context) error) {
	for ctx.Err() == nil {
		next := w.Interval
		if err := w.Write(ctx, held); err != nil && ctx.Err() == nil {
			w.Errors.Error("cannot write the snapshot", "cause", db.Cause(err))
			next = min(w.Retry, w.Interval)
		}
		t := time.NewTimer(next)
		select {
		case <-ctx.Done():
			t.Stop()
		case <-t.C:
		}
	}
}

// Write builds one snapshot and makes it current.
func (w *Writer) Write(ctx context.Context, held func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	start := w.Now()
	// Before the database is read: a change that the reading misses is committed
	// later, so published later, so found from these offsets on.
	offsets, err := w.offsets(ctx)
	if err != nil {
		return db.Step("read the ends of the partitions", err)
	}
	s, pending, err := w.read(ctx)
	if err != nil {
		return err
	}
	s.Offsets = offsets
	if w.AfterRead != nil {
		w.AfterRead()
	}
	if err := w.published(ctx, pending, held); err != nil {
		return err
	}

	current, files, err := w.listing(ctx)
	if err != nil {
		return db.Step("read the files of the snapshots", err)
	}
	now := w.Now()
	s.CreatedMs = now.UnixMilli()
	// Also above the files that never got a pointer.
	s.Version = max(uint64(s.CreatedMs), current+1, slices.Max(append(files, 0))+1)
	data, err := encode(s)
	if err != nil {
		return db.Step("encode the snapshot", err)
	}
	if err := put(ctx, w.Files, s.Version, data, held); err != nil {
		return err
	}
	w.seconds.Set(w.Now().Sub(start).Seconds())
	w.size.Set(float64(len(data)))
	w.campaigns.Set(float64(len(s.Campaigns)))
	w.version.Set(float64(s.Version))
	w.Log.Info("snapshot written", "version", s.Version, "campaigns", len(s.Campaigns), "bytes", len(data),
		"ms", w.Now().Sub(start).Milliseconds())

	if err := w.clean(ctx, held); err != nil {
		w.Errors.Error("cannot remove old snapshots", "cause", db.Cause(err))
	}
	return nil
}

func (w *Writer) offsets(ctx context.Context) ([]*dspv1.PartitionOffset, error) {
	producer, err := kafka.NewProducer(w.Brokers, kafka.CampaignUpdates)
	if err != nil {
		return nil, err
	}
	// It has written nothing: nothing to flush.
	defer func() { _ = producer.Close(ctx) }()
	ends, err := producer.PartitionEnds(ctx)
	if err != nil {
		return nil, err
	}
	var out []*dspv1.PartitionOffset
	for _, p := range slices.Sorted(maps.Keys(ends)) {
		out = append(out, &dspv1.PartitionOffset{Partition: p, NextOffset: ends[p]})
	}
	return out, nil
}

// published waits until the records of outbox up to the number last are
// confirmed by Kafka. Only then may the snapshot become current: a record that
// the reading saw and that is not marked yet may be in Kafka already, and be
// sent again after the offsets of the snapshot. A reader must then find the
// newer versions behind that repeat, or it would take a stopped campaign for a
// new one that is active. Records that commit later are not waited for, so a
// stream of changes does not hold the snapshot back.
func (w *Writer) published(ctx context.Context, last int64, held func(context.Context) error) error {
	for last > 0 {
		if err := held(ctx); err != nil {
			return db.Step("wait for the publication", err)
		}
		var waiting bool
		if err := w.Pool.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NULL AND topic = $1 AND id <= $2)",
			kafka.CampaignUpdates, last).Scan(&waiting); err != nil {
			return db.Step("wait for the publication", err)
		}
		if !waiting {
			return nil
		}
		t := time.NewTimer(publishedPoll)
		select {
		case <-ctx.Done():
			t.Stop()
			return db.Step("wait for the publication", ctx.Err())
		case <-t.C:
		}
	}
	return nil
}

// read takes the campaigns and the kill switch of one moment of the database,
// and the number of the last record of outbox of that moment that is not marked
// as published, 0 if all are.
func (w *Writer) read(ctx context.Context) (*dspv1.Snapshot, int64, error) {
	s := &dspv1.Snapshot{}
	var pending int64
	now := w.Business.Now()
	err := pgx.BeginTxFunc(ctx, w.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			if err := tx.QueryRow(ctx,
				"SELECT coalesce(max(id), 0) FROM outbox WHERE published_at IS NULL AND topic = $1",
				kafka.CampaignUpdates).Scan(&pending); err != nil {
				return db.Step("find what is not published", err)
			}
			rows, err := tx.Query(ctx, `SELECT c.id FROM campaign c JOIN advertiser a ON a.id = c.advertiser_id
WHERE c.status = 'active' AND a.status = 'active' AND c.starts_at <= $1 AND (c.ends_at IS NULL OR c.ends_at > $2)
    AND EXISTS (SELECT 1 FROM creative v WHERE v.campaign_id = c.id AND v.moderation = 'approved')`,
				now.Add(ahead), now)
			if err != nil {
				return db.Step("find campaigns", err)
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
			if err != nil {
				return db.Step("find campaigns", err)
			}
			records, err := catalog.Load(ctx, tx, ids)
			if err != nil {
				return err
			}
			s.Campaigns = make([]*dspv1.Campaign, len(records))
			for i := range records {
				s.Campaigns[i] = records[i].Proto()
			}
			var on bool
			var version int64
			err = tx.QueryRow(ctx, "SELECT engaged, version FROM kill_switch").Scan(&on, &version)
			switch {
			case errors.Is(err, pgx.ErrNoRows): // never touched
			case err != nil:
				return db.Step("read the kill switch", err)
			default:
				s.KillSwitch = &dspv1.KillSwitch{On: on, Version: uint64(version)}
			}
			return nil
		})
	if err != nil {
		return nil, 0, db.Step("read the database", err)
	}
	return s, pending, nil
}

// Pointer is snapshots/current.json.
type pointer struct {
	Version uint64 `json:"version"`
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

func encode(s *dspv1.Snapshot) ([]byte, error) {
	raw, err := proto.Marshal(s)
	if err != nil {
		return nil, err
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	data := encoder.EncodeAll(raw, nil)
	return data, encoder.Close()
}

func path(version uint64) string { return prefix + strconv.FormatUint(version, 10) + ".pb.zst" }

// put writes the file, then the pointer to it (decision 012).
func put(ctx context.Context, store blob.Store, version uint64, data []byte,
	held func(context.Context) error,
) error {
	if err := held(ctx); err != nil {
		return db.Step("before the file", err)
	}
	if err := store.Put(ctx, path(version), bytes.NewReader(data)); err != nil {
		return db.Step("write the snapshot", err)
	}
	sum := sha256.Sum256(data)
	p, err := json.Marshal(&pointer{version, path(version), int64(len(data)), hex.EncodeToString(sum[:])})
	if err != nil {
		return db.Step("encode the pointer", err)
	}
	// A leader that slept must not move the pointer back.
	if err := held(ctx); err != nil {
		return db.Step("before the pointer", err)
	}
	current, err := readPointer(ctx, store)
	if err != nil {
		return db.Step("read the pointer", err)
	}
	if current >= version {
		return db.Step("write the pointer", errors.New("a newer snapshot is current"))
	}
	if err := store.Put(ctx, pointerKey, bytes.NewReader(p)); err != nil {
		return db.Step("write the pointer", err)
	}
	return nil
}

// readPointer gives the version the pointer names, 0 without a pointer. A
// pointer that cannot be read as one is 0 too: it is replaced, and the version
// stays above the files.
func readPointer(ctx context.Context, store blob.Store) (version uint64, err error) {
	r, err := store.Open(ctx, pointerKey)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	data, err := io.ReadAll(io.LimitReader(r, 64<<10))
	if err != nil {
		return 0, err
	}
	var p pointer
	if json.Unmarshal(data, &p) != nil {
		return 0, nil
	}
	return p.Version, nil
}

// listing gives the version of the pointer and those of the files.
func (w *Writer) listing(ctx context.Context) (current uint64, files []uint64, err error) {
	if current, err = readPointer(ctx, w.Files); err != nil {
		return 0, nil, err
	}
	keys, err := w.Files.List(ctx, prefix)
	if err != nil {
		return 0, nil, err
	}
	for _, key := range keys {
		if m := fileForm.FindStringSubmatch(key); m != nil {
			if v, err := strconv.ParseUint(m[1], 10, 64); err == nil {
				files = append(files, v)
			}
		}
	}
	return current, files, nil
}

// clean keeps the newest files and the one of the pointer, and removes what
// killed writers left.
func (w *Writer) clean(ctx context.Context, held func(context.Context) error) error {
	if err := held(ctx); err != nil {
		return err
	}
	current, files, err := w.listing(ctx)
	if err != nil {
		return err
	}
	slices.SortFunc(files, func(a, b uint64) int { return cmp.Compare(b, a) }) // newest first
	for i, v := range files {
		if i >= kept && v != current {
			if err := w.Files.Delete(ctx, path(v)); err != nil {
				return err
			}
		}
	}
	_, err = w.Files.RemoveTemp(ctx, tempAge)
	return err
}
