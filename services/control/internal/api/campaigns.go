package api

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/url"
	"slices"
	"strconv"

	"github.com/jackc/pgx/v5"

	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/journal"
	"dsp-lab/services/control/internal/keys"
)

// campaignBody stands for the campaign in the table of routes.
var campaignBody = catalog.Campaign{}

type campaignRequest struct {
	AdvertiserID int32 `json:"advertiser_id"`
	catalog.Fields
}

// campaignPatch changes the fields that are in the body; null clears those that
// may be empty. "targeting" is replaced as a whole.
type campaignPatch struct {
	catalog.Fields
	Status *string `json:"status"` // only "archived"
}

// CampaignList is a page of GET /v1/campaigns.
type CampaignList struct {
	Items      []catalog.Campaign `json:"items"`
	NextCursor string             `json:"next_cursor,omitempty"` // empty: the last page
}

// ownCampaign hides the campaigns of others: they do not exist for the caller.
func (c *call) ownCampaign(rec *catalog.Record, err error) error {
	if errors.Is(err, catalog.ErrNotFound) || (err == nil && !c.who.Owns(rec.AdvertiserID)) {
		return notFound
	}
	return err
}

func (a *api) check(c *call, tx pgx.Tx, advertiserID int32, f *catalog.Fields) error {
	f.Normalize()
	err := f.Validate(a.exchangeIDs)
	if err == nil {
		err = catalog.CheckSegments(c.ctx, tx, advertiserID, &f.Targeting)
	}
	return asProblem(err)
}

func asProblem(err error) error {
	var wrong *catalog.Invalid
	if errors.As(err, &wrong) {
		return unprocessable(wrong.Error())
	}
	return err
}

func (a *api) createCampaign(c *call) error {
	var req campaignRequest
	if err := a.read(c, &req); err != nil {
		return err
	}
	var created catalog.Record
	err := a.tx(c, func(tx pgx.Tx) error {
		if err := c.ownAdvertiser(tx, req.AdvertiserID); err != nil {
			return err
		}
		if err := a.check(c, tx, req.AdvertiserID, &req.Fields); err != nil {
			return err
		}
		id, err := catalog.Insert(c.ctx, tx, req.AdvertiserID, &req.Fields)
		if err != nil {
			return err
		}
		if created, err = catalog.Get(c.ctx, tx, id); err != nil {
			return err
		}
		return record(c, tx, "create", nil, &created)
	})
	if err != nil {
		return err
	}
	c.setVersion(created.Version)
	c.w.Header().Set("Location", "/v1/campaigns/"+strconv.Itoa(int(created.ID)))
	return a.answer(c, created.Campaign)
}

// record writes the two records of a change of a campaign: audit_log and outbox.
func record(c *call, tx pgx.Tx, action string, before []byte, after *catalog.Record) error {
	data, err := json.Marshal(&after.Campaign)
	if err != nil {
		return err
	}
	err = journal.Audit(c.ctx, tx, journal.Entry{
		KeyID: &c.who.KeyID, Action: action, Entity: "campaign", EntityID: int64(after.ID),
		Before: before, After: data,
	})
	if err != nil {
		return err
	}
	return journal.Campaign(c.ctx, tx, after.Proto())
}

// change is the only way a campaign is changed by the API. Under the lock of the
// campaign it checks the owner, the version and the archive, lets f change the
// copy it is given, and if that made a difference writes the campaign with a new
// version, audit_log and outbox. f may also add or change creatives: it then
// reports so.
func (a *api) change(c *call, id int32, action string,
	f func(tx pgx.Tx, rec *catalog.Record) (creatives bool, err error),
) (catalog.Record, error) {
	var result catalog.Record
	err := a.tx(c, func(tx pgx.Tx) error {
		rec, err := catalog.Lock(c.ctx, tx, id)
		if err := c.ownCampaign(&rec, err); err != nil {
			return err
		}
		if err := c.checkVersion(rec.Version); err != nil {
			return err
		}
		if rec.Status == catalog.Archived {
			return conflict("the campaign is archived")
		}
		before, err := json.Marshal(&rec.Campaign)
		if err != nil {
			return err
		}
		changed, err := f(tx, &rec)
		if err != nil {
			return err
		}
		now, err := json.Marshal(&rec.Campaign)
		if err != nil {
			return err
		}
		if !changed && bytes.Equal(before, now) {
			result = rec
			return nil // nothing to tell anyone
		}
		err = catalog.Update(c.ctx, tx, &rec.Campaign)
		if errors.Is(err, catalog.ErrStale) {
			return stale
		}
		if err != nil {
			return err
		}
		if result, err = catalog.Get(c.ctx, tx, id); err != nil {
			return err
		}
		return record(c, tx, action, before, &result)
	})
	return result, err
}

func (a *api) answerCampaign(c *call, rec *catalog.Record) error {
	c.setVersion(rec.Version)
	return a.answer(c, rec.Campaign)
}

func (a *api) getCampaign(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	var rec catalog.Record
	err = a.snapshot(c, func(tx pgx.Tx) error {
		var err error
		rec, err = catalog.Get(c.ctx, tx, id)
		return c.ownCampaign(&rec, err)
	})
	if err != nil {
		return err
	}
	return a.answerCampaign(c, &rec)
}

func (a *api) patchCampaign(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	data, err := a.body(c)
	if err != nil {
		return err
	}
	// First on its own: a wrong body is told apart from the state it meets.
	if err := decode(data, &campaignPatch{}); err != nil {
		return err
	}
	var present map[string]jsontext.Value
	if err := decode(data, &present); err != nil {
		return err
	}
	rec, err := a.change(c, id, "update", func(tx pgx.Tx, rec *catalog.Record) (bool, error) {
		patch := campaignPatch{Fields: rec.Fields}
		if _, ok := present["targeting"]; ok {
			patch.Targeting = catalog.Targeting{}
		}
		// The body is laid over the current values. rec is this request's own
		// copy, so what the pointers and lists share with it does not matter:
		// "before" is already encoded.
		if err := decode(data, &patch); err != nil {
			return false, err
		}
		// Only a new campaign without the field gets the default: here the
		// campaign has a pacing, and an empty one must not replace it.
		if patch.Pacing == "" {
			return false, unprocessable("pacing: want even or asap")
		}
		_, archive := present["status"]
		// A campaign that no longer passes the checks, say of an exchange that
		// was removed, can still be archived: nothing else of it is changed.
		if !archive || len(present) > 1 {
			if err := a.check(c, tx, rec.AdvertiserID, &patch.Fields); err != nil {
				return false, err
			}
		}
		if archive {
			if patch.Status == nil || *patch.Status != catalog.Archived {
				return false, unprocessable("status: only archived can be set here, see pause and resume")
			}
			rec.Status = catalog.Archived
		}
		rec.Fields = patch.Fields
		return false, nil
	})
	if err != nil {
		return err
	}
	return a.answerCampaign(c, &rec)
}

func (a *api) pause(c *call) error  { return a.setStatus(c, "pause", catalog.Paused) }
func (a *api) resume(c *call) error { return a.setStatus(c, "resume", catalog.Active) }

func (a *api) setStatus(c *call, action, status string) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	rec, err := a.change(c, id, action, func(_ pgx.Tx, rec *catalog.Record) (bool, error) {
		rec.Status = status
		return false, nil
	})
	if err != nil {
		return err
	}
	return a.answerCampaign(c, &rec)
}

var listParameters = []string{"advertiser_id", "status", "cursor"}

func (a *api) listCampaigns(c *call) error {
	query, err := url.ParseQuery(c.r.URL.RawQuery)
	if err != nil {
		return badRequest("wrong query")
	}
	for name, values := range query {
		if !slices.Contains(listParameters, name) || len(values) != 1 {
			return badRequest("unknown or repeated query parameter")
		}
	}
	var advertiser, after int32
	if query.Has("advertiser_id") {
		if advertiser, err = parseID(query.Get("advertiser_id")); err != nil {
			return badRequest("wrong advertiser_id")
		}
		if !c.who.Owns(advertiser) {
			return notFound
		}
	}
	if c.who.Role != keys.Admin {
		advertiser = c.who.AdvertiserID
	}
	if cursor := query.Get("cursor"); cursor != "" {
		if after, err = parseID(cursor); err != nil {
			return badRequest("wrong cursor")
		}
	}
	status := query.Get("status")
	if query.Has("status") && !slices.Contains(
		[]string{catalog.Draft, catalog.Active, catalog.Paused, catalog.Archived}, status) {
		return badRequest("wrong status")
	}

	list := CampaignList{Items: []catalog.Campaign{}}
	err = a.snapshot(c, func(tx pgx.Tx) error {
		// One more than a page tells whether there is a next one.
		rows, err := tx.Query(c.ctx, `SELECT id FROM campaign
WHERE id > $1 AND ($2::integer = 0 OR advertiser_id = $2) AND ($3::text = '' OR status = $3)
ORDER BY id LIMIT $4`, after, advertiser, status, a.PageSize+1)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
		if err != nil {
			return err
		}
		if len(ids) > a.PageSize {
			ids = ids[:a.PageSize]
			list.NextCursor = strconv.Itoa(int(ids[len(ids)-1]))
		}
		records, err := catalog.Load(c.ctx, tx, ids)
		if err != nil {
			return err
		}
		for i := range records {
			list.Items = append(list.Items, records[i].Campaign)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return a.answer(c, list)
}
