package api

import (
	"errors"
	"slices"
	"strconv"

	"github.com/jackc/pgx/v5"

	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
)

// Stand for the bodies of a creative in the table of routes.
var (
	creativeBody   = catalog.CreativeFields{}
	creativeAnswer = catalog.Creative{}
)

type moderationRequest struct {
	Status string `json:"status"` // approved or rejected
}

func (a *api) createCreative(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	var req catalog.CreativeFields
	if err := a.read(c, &req); err != nil {
		return err
	}
	var creative int32
	rec, err := a.change(c, id, "add_creative", func(tx pgx.Tx, rec *catalog.Record) (bool, error) {
		if len(rec.Creatives) >= catalog.MaxCreatives {
			return false, unprocessable("a campaign has at most " + strconv.Itoa(catalog.MaxCreatives) + " creatives")
		}
		req.Normalize()
		if err := req.Validate(); err != nil {
			return false, asProblem(err)
		}
		var err error
		creative, err = catalog.InsertCreative(c.ctx, tx, id, &req)
		return true, err
	})
	if err != nil {
		return err
	}
	return a.answerCreative(c, &rec, creative)
}

// answerCreative answers with the creative and the version of its campaign.
func (a *api) answerCreative(c *call, rec *catalog.Record, id int32) error {
	i := slices.IndexFunc(rec.Creatives, func(cr catalog.Creative) bool { return cr.ID == id })
	if i < 0 {
		return db.Step("find the creative in its campaign", errors.New("not there"))
	}
	c.setVersion(rec.Version)
	return a.answer(c, rec.Creatives[i])
}

func (a *api) moderate(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	var req moderationRequest
	if err := a.read(c, &req); err != nil {
		return err
	}
	// The campaign of a creative never changes: it is read before the lock.
	var campaign int32
	err = a.Pool.QueryRow(c.ctx, "SELECT campaign_id FROM creative WHERE id = $1", id).Scan(&campaign)
	if errors.Is(err, pgx.ErrNoRows) {
		return notFound
	}
	if err != nil {
		return err
	}
	rec, err := a.change(c, campaign, "moderate_creative", func(tx pgx.Tx, rec *catalog.Record) (bool, error) {
		if req.Status != catalog.Approved && req.Status != catalog.Rejected {
			return false, unprocessable("status: want approved or rejected")
		}
		tag, err := tx.Exec(c.ctx, "UPDATE creative SET moderation = $2 WHERE id = $1 AND moderation <> $2",
			id, req.Status)
		return err == nil && tag.RowsAffected() > 0, err
	})
	if err != nil {
		return err
	}
	return a.answerCreative(c, &rec, id)
}
