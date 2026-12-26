// Package journal writes what goes with every change in its transaction: the
// record of audit_log and the message of outbox.
//
// The publisher takes the unpublished records of outbox in the order of their
// numbers. Records of one object get their numbers under the lock of its row, so
// they follow the order of its versions. Across objects a smaller number may be
// committed later: the publisher must not remember "the last number seen".
package journal

import (
	"context"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/kafka"
	"dsp-lab/services/control/internal/db"
)

// KillSwitchKey is the key of the messages of the kill switch.
const KillSwitchKey = "ks"

// HeartbeatKey is the key of the heartbeats of the publisher. They do not go
// through outbox.
const HeartbeatKey = "hb"

// Writer is what the records are written with: a transaction, or a queue of
// statements of one.
type Writer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Entry is a record of audit_log. Before and After are JSON, nil for none. They
// never hold keys or their hashes.
type Entry struct {
	KeyID         *int32 // nil: not made with a key of the API
	Action        string
	Entity        string
	EntityID      int64
	Before, After []byte
}

// Audit writes the record.
func Audit(ctx context.Context, tx Writer, e Entry) error {
	_, err := tx.Exec(ctx, `INSERT INTO audit_log (api_key_id, action, entity, entity_id, before, after)
VALUES ($1, $2, $3, $4, $5, $6)`, e.KeyID, e.Action, e.Entity, e.EntityID, jsonb(e.Before), jsonb(e.After))
	if err != nil {
		return db.Step("write audit_log", err)
	}
	return nil
}

func jsonb(b []byte) *string {
	if b == nil {
		return nil
	}
	s := string(b)
	return &s
}

// Campaign queues the whole state of a campaign.
func Campaign(ctx context.Context, tx Writer, c *dspv1.Campaign) error {
	return add(ctx, tx, "c"+strconv.FormatUint(uint64(c.GetId()), 10),
		&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: c}})
}

// Segment queues the description of a segment.
func Segment(ctx context.Context, tx Writer, s *dspv1.Segment) error {
	return add(ctx, tx, "s"+strconv.FormatUint(uint64(s.GetId()), 10),
		&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Segment{Segment: s}})
}

// SegmentUpload queues the news of an uploaded list of users.
func SegmentUpload(ctx context.Context, tx Writer, u *dspv1.SegmentUpload) error {
	return add(ctx, tx, "u"+strconv.FormatUint(u.GetId(), 10),
		&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_SegmentUpload{SegmentUpload: u}})
}

// KillSwitch queues the state of the kill switch.
func KillSwitch(ctx context.Context, tx Writer, k *dspv1.KillSwitch) error {
	return add(ctx, tx, KillSwitchKey, &dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_KillSwitch{KillSwitch: k}})
}

func add(ctx context.Context, tx Writer, key string, m *dspv1.CampaignUpdate) error {
	payload, err := proto.Marshal(m)
	if err != nil {
		return db.Step("encode the message", err)
	}
	// The transaction gets its number before the record gets its own: the
	// publisher counts on it to know which numbers can still appear. The
	// condition is evaluated before the default of the column "id".
	if _, err := tx.Exec(ctx, `INSERT INTO outbox (topic, key, payload)
SELECT $1::text, $2::bytea, $3::bytea WHERE pg_current_xact_id() IS NOT NULL`,
		kafka.CampaignUpdates, []byte(key), payload); err != nil {
		return db.Step("write outbox", err)
	}
	return nil
}
