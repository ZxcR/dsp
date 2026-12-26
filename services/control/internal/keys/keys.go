// Package keys holds the access keys of the API. The database has only their
// SHA-256.
package keys

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/journal"
)

// Roles of a key.
const (
	Admin      = "admin"
	Advertiser = "advertiser"
)

// Errors of the package. Their texts hold no key.
var (
	ErrUnknown      = errors.New("keys: no such key")
	ErrNoAdvertiser = errors.New("keys: no such advertiser")
)

// adminLock keeps two instances apart while they set the key of the
// administrator.
const adminLock int64 = 0x6473706b6579 // "dspkey"

// Principal is who a key belongs to.
type Principal struct {
	KeyID        int32
	Role         string
	AdvertiserID int32 // 0 for the administrator
}

// Owns reports whether the principal may see what belongs to the advertiser.
func (p Principal) Owns(advertiserID int32) bool {
	return p.Role == Admin || p.AdvertiserID == advertiserID
}

// Bearer takes the key out of the value of an authorization header, "Bearer
// <key>".
func Bearer(header string) (key string, ok bool) {
	scheme, key, _ := strings.Cut(header, " ")
	if !strings.EqualFold(scheme, "Bearer") || key == "" {
		return "", false
	}
	return key, true
}

// Hash is what the database keeps of a key.
func Hash(key string) []byte {
	sum := sha256.Sum256([]byte(key))
	return sum[:]
}

// Find returns the owner of a key that is not revoked. An unknown and a revoked
// key give the same ErrUnknown.
func Find(ctx context.Context, q db.Querier, key string) (Principal, error) {
	var p Principal
	err := q.QueryRow(ctx, `SELECT id, role, coalesce(advertiser_id, 0) FROM api_key
WHERE key_sha256 = $1 AND revoked_at IS NULL`, Hash(key)).Scan(&p.KeyID, &p.Role, &p.AdvertiserID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Principal{}, ErrUnknown
	}
	if err != nil {
		return Principal{}, db.Step("read api_key", err)
	}
	return p, nil
}

// SetAdmin makes key the only key of the administrator: the earlier ones are
// revoked. An empty key leaves the administrator without any.
func SetAdmin(ctx context.Context, pool *pgxpool.Pool, key string) error {
	var hash []byte
	if key != "" {
		hash = Hash(key)
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", adminLock); err != nil {
			return db.Step("lock", err)
		}
		if err := revoke(ctx, tx, `role = 'admin' AND key_sha256 IS DISTINCT FROM $1`, hash); err != nil &&
			!errors.Is(err, ErrUnknown) {
			return err
		}
		if hash == nil {
			return nil
		}
		var id int32
		err := tx.QueryRow(ctx, `INSERT INTO api_key (role, key_sha256) VALUES ('admin', $1)
ON CONFLICT (key_sha256) DO UPDATE SET revoked_at = NULL
WHERE api_key.role = 'admin' AND api_key.revoked_at IS NOT NULL RETURNING id`, hash).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // already in force
		}
		if err != nil {
			return db.Step("write api_key", err)
		}
		return journal.Audit(ctx, tx, journal.Entry{Action: "create", Entity: "api_key", EntityID: int64(id)})
	})
}

// Create makes a new key of an advertiser. The key is returned this once.
func Create(ctx context.Context, pool *pgxpool.Pool, advertiserID int32) (key string, id int32, err error) {
	var b [32]byte
	_, _ = rand.Read(b[:]) // never fails: the program stops instead
	key = "dsp_" + hex.EncodeToString(b[:])
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var found bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM advertiser WHERE id = $1)", advertiserID).
			Scan(&found); err != nil {
			return db.Step("read advertiser", err)
		}
		if !found {
			return ErrNoAdvertiser
		}
		if err := tx.QueryRow(ctx, `INSERT INTO api_key (advertiser_id, role, key_sha256)
VALUES ($1, 'advertiser', $2) RETURNING id`, advertiserID, Hash(key)).Scan(&id); err != nil {
			return db.Step("write api_key", err)
		}
		return journal.Audit(ctx, tx, journal.Entry{Action: "create", Entity: "api_key", EntityID: int64(id)})
	})
	if err != nil {
		return "", 0, err
	}
	return key, id, nil
}

// Revoke revokes the key with the number id. ErrUnknown: there is no such key in
// force.
func Revoke(ctx context.Context, pool *pgxpool.Pool, id int32) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return revoke(ctx, tx, "id = $1", id) })
}

// RevokeAdvertiser revokes all keys of an advertiser.
func RevokeAdvertiser(ctx context.Context, pool *pgxpool.Pool, advertiserID int32) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return revoke(ctx, tx, "advertiser_id = $1", advertiserID)
	})
}

// revoke revokes the keys in force that match where, a constant of this package.
func revoke(ctx context.Context, tx pgx.Tx, where string, arg any) error {
	rows, err := tx.Query(ctx, "UPDATE api_key SET revoked_at = now() WHERE revoked_at IS NULL AND "+where+
		" RETURNING id", arg)
	if err != nil {
		return db.Step("write api_key", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	if err != nil {
		return db.Step("write api_key", err)
	}
	for _, id := range ids {
		if err := journal.Audit(ctx, tx, journal.Entry{Action: "revoke", Entity: "api_key", EntityID: int64(id)}); err != nil {
			return err
		}
	}
	if len(ids) == 0 {
		return ErrUnknown
	}
	return nil
}
