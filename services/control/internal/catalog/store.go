package catalog

import (
	"context"
	"encoding/json/v2"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"

	"dsp-lab/services/control/internal/db"
)

var (
	// ErrNotFound is the absence of a campaign.
	ErrNotFound = errors.New("catalog: no such campaign")
	// ErrStale is a change of a version that is no longer the current one.
	ErrStale = errors.New("catalog: the campaign has another version")
)

const selectCampaigns = `SELECT c.id, c.advertiser_id, c.status, c.version, c.name, c.goal, c.goal_price_micros,
    c.max_bid_micros, c.daily_budget_micros, c.total_budget_micros, c.pacing, c.freq_count, c.freq_hours,
    c.targeting, c.starts_at, c.ends_at, a.timezone, a.status
FROM campaign c JOIN advertiser a ON a.id = c.advertiser_id
WHERE c.id = ANY($1) ORDER BY c.id`

// Load reads the campaigns with the numbers ids that exist, with all their
// creatives, in the order of the numbers. The two queries agree only inside a
// repeatable read transaction or under the lock of Lock.
func Load(ctx context.Context, q db.Querier, ids []int32) ([]Record, error) {
	rows, err := q.Query(ctx, selectCampaigns, ids)
	if err != nil {
		return nil, db.Step("read campaigns", err)
	}
	records, err := pgx.CollectRows(rows, scanRecord)
	if err != nil {
		return nil, db.Step("read campaigns", err)
	}
	at := make(map[int32]int, len(records))
	for i := range records {
		at[records[i].ID] = i
	}
	rows, err = q.Query(ctx, `SELECT id, campaign_id, moderation, width, height, image_url, landing_url, adomain,
    iab_categories, coalesce(erid, '') FROM creative WHERE campaign_id = ANY($1) ORDER BY id`, ids)
	if err != nil {
		return nil, db.Step("read creatives", err)
	}
	creatives, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (c Creative, err error) {
		err = row.Scan(&c.ID, &c.CampaignID, &c.Moderation, &c.Width, &c.Height, &c.ImageURL, &c.LandingURL,
			&c.ADomain, &c.IABCategories, &c.ERID)
		return c, err
	})
	if err != nil {
		return nil, db.Step("read creatives", err)
	}
	for _, c := range creatives {
		if i, ok := at[c.CampaignID]; ok {
			records[i].Creatives = append(records[i].Creatives, c)
		}
	}
	return records, nil
}

func scanRecord(row pgx.CollectableRow) (r Record, err error) {
	var targeting []byte
	err = row.Scan(&r.ID, &r.AdvertiserID, &r.Status, &r.Version, &r.Name, &r.Goal, &r.GoalPriceMicros,
		&r.MaxBidMicros, &r.DailyBudgetMicros, &r.TotalBudgetMicros, &r.Pacing, &r.FreqCount, &r.FreqHours,
		&targeting, &r.StartsAt, &r.EndsAt, &r.Timezone, &r.AdvertiserStatus)
	if err != nil {
		return r, err
	}
	r.StartsAt = r.StartsAt.UTC()
	if r.EndsAt != nil {
		end := r.EndsAt.UTC()
		r.EndsAt = &end
	}
	r.Creatives = []Creative{}
	if err := json.Unmarshal(targeting, &r.Targeting); err != nil {
		return r, db.Step("targeting of a campaign", err)
	}
	return r, nil
}

// Get reads one campaign.
func Get(ctx context.Context, q db.Querier, id int32) (Record, error) {
	records, err := Load(ctx, q, []int32{id})
	if err != nil {
		return Record{}, err
	}
	if len(records) == 0 {
		return Record{}, ErrNotFound
	}
	return records[0], nil
}

// Lock reads one campaign and holds its row to the end of the transaction. Every
// change of a campaign or of its creatives goes through it: the versions and the
// records of the outbox of one campaign then follow one order.
func Lock(ctx context.Context, tx pgx.Tx, id int32) (Record, error) {
	var got int32
	err := tx.QueryRow(ctx, "SELECT id FROM campaign WHERE id = $1 FOR UPDATE", id).Scan(&got)
	if errors.Is(err, pgx.ErrNoRows) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, db.Step("lock campaign", err)
	}
	return Get(ctx, tx, id)
}

// Insert adds a campaign in the state draft with version 1 and returns its
// number. The fields are normalized and valid.
func Insert(ctx context.Context, tx pgx.Tx, advertiserID int32, f *Fields) (int32, error) {
	targeting, err := json.Marshal(&f.Targeting)
	if err != nil {
		return 0, db.Step("targeting", err)
	}
	var id int32
	err = tx.QueryRow(ctx, `INSERT INTO campaign (advertiser_id, name, goal, goal_price_micros, max_bid_micros,
    daily_budget_micros, total_budget_micros, pacing, freq_count, freq_hours, targeting, starts_at, ends_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) RETURNING id`,
		advertiserID, f.Name, f.Goal, f.GoalPriceMicros, f.MaxBidMicros, f.DailyBudgetMicros, f.TotalBudgetMicros,
		f.Pacing, f.FreqCount, f.FreqHours, string(targeting), f.StartsAt, f.EndsAt).Scan(&id)
	if err != nil {
		return 0, db.Step("insert campaign", err)
	}
	return id, nil
}

// Update writes the status and the fields of c over the version c.Version and
// raises the version by one. It gives ErrStale if the row has another version:
// a second guard behind the lock of Lock.
func Update(ctx context.Context, tx pgx.Tx, c *Campaign) error {
	targeting, err := json.Marshal(&c.Targeting)
	if err != nil {
		return db.Step("targeting", err)
	}
	f := &c.Fields
	tag, err := tx.Exec(ctx, `UPDATE campaign SET status = $2, name = $3, goal = $4, goal_price_micros = $5,
    max_bid_micros = $6, daily_budget_micros = $7, total_budget_micros = $8, pacing = $9, freq_count = $10,
    freq_hours = $11, targeting = $12, starts_at = $13, ends_at = $14, version = version + 1, updated_at = now()
WHERE id = $1 AND version = $15`,
		c.ID, c.Status, f.Name, f.Goal, f.GoalPriceMicros, f.MaxBidMicros, f.DailyBudgetMicros, f.TotalBudgetMicros,
		f.Pacing, f.FreqCount, f.FreqHours, string(targeting), f.StartsAt, f.EndsAt, c.Version)
	if err != nil {
		return db.Step("update campaign", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrStale
	}
	return nil
}

// InsertCreative adds a creative that waits for moderation and returns its
// number. The caller holds the lock of the campaign.
func InsertCreative(ctx context.Context, tx pgx.Tx, campaignID int32, c *CreativeFields) (int32, error) {
	var id int32
	err := tx.QueryRow(ctx, `INSERT INTO creative (campaign_id, width, height, image_url, landing_url, adomain,
    iab_categories, erid) VALUES ($1, $2, $3, $4, $5, $6, $7, nullif($8, '')) RETURNING id`,
		campaignID, c.Width, c.Height, c.ImageURL, c.LandingURL, c.ADomain, c.IABCategories, c.ERID).Scan(&id)
	if err != nil {
		return 0, db.Step("insert creative", err)
	}
	return id, nil
}

// CheckSegments checks that every segment of the targeting is one of the
// advertiser.
func CheckSegments(ctx context.Context, q db.Querier, advertiserID int32, t *Targeting) error {
	for _, l := range []struct {
		field string
		list  []uint32
	}{{"targeting.segments_any", t.SegmentsAny}, {"targeting.segments_none", t.SegmentsNone}} {
		if len(l.list) == 0 {
			continue
		}
		ids := make([]int64, len(l.list))
		for i, id := range l.list {
			ids[i] = int64(id)
		}
		slices.Sort(ids)
		ids = slices.Compact(ids)
		var n int
		err := q.QueryRow(ctx, "SELECT count(*) FROM segment WHERE advertiser_id = $1 AND id = ANY($2::bigint[])",
			advertiserID, ids).Scan(&n)
		if err != nil {
			return db.Step("read segments", err)
		}
		if n != len(ids) {
			return invalid(l.field, "unknown segment")
		}
	}
	return nil
}
