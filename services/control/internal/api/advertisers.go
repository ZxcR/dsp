package api

import (
	"encoding/json/v2"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"

	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/journal"
)

// Advertiser is a client of the DSP.
type Advertiser struct {
	ID       int32  `json:"id"`
	Name     string `json:"name"`
	Timezone string `json:"timezone"`
	Currency string `json:"currency"`
	Status   string `json:"status"`
}

type advertiserRequest struct {
	Name     string `json:"name"`
	Timezone string `json:"timezone"` // empty: the default of the database
	Currency string `json:"currency"` // empty: the default of the database
}

const unknownCurrency = "currency: the exchanges do not trade in it"

const selectAdvertiser = "SELECT id, name, timezone, currency, status FROM advertiser WHERE id = $1"

func (a *api) createAdvertiser(c *call) error {
	var req advertiserRequest
	if err := a.read(c, &req); err != nil {
		return err
	}
	if err := catalog.CheckName("name", req.Name); err != nil {
		return asProblem(err)
	}
	if req.Timezone != "" {
		if err := catalog.CheckTimezone(req.Timezone); err != nil {
			return asProblem(err)
		}
	}
	// Before the column char(3) sees it: it refuses a long text with an error of
	// its own and cuts trailing spaces.
	if req.Currency != "" && !a.knownCurrency(req.Currency) {
		return unprocessable(unknownCurrency)
	}
	var got Advertiser
	err := a.tx(c, func(tx pgx.Tx) error {
		var id int32
		if err := tx.QueryRow(c.ctx, "INSERT INTO advertiser (name) VALUES ($1) RETURNING id", req.Name).
			Scan(&id); err != nil {
			return err
		}
		// What is not given keeps the default of the table.
		if _, err := tx.Exec(c.ctx, `UPDATE advertiser SET timezone = coalesce(nullif($2, ''), timezone),
    currency = coalesce(nullif($3, ''), currency) WHERE id = $1`, id, req.Timezone, req.Currency); err != nil {
			return err
		}
		var err error
		if got, err = readAdvertiser(c, tx, id); err != nil {
			return err
		}
		// Money of the campaigns goes to the exchanges as it is.
		if !a.knownCurrency(got.Currency) {
			return unprocessable(unknownCurrency)
		}
		after, err := json.Marshal(&got)
		if err != nil {
			return err
		}
		return journal.Audit(c.ctx, tx, journal.Entry{
			KeyID: &c.who.KeyID, Action: "create", Entity: "advertiser", EntityID: int64(id), After: after,
		})
	})
	if err != nil {
		return err
	}
	c.w.Header().Set("Location", "/v1/advertisers/"+strconv.Itoa(int(got.ID)))
	return a.answer(c, got)
}

func readAdvertiser(c *call, tx pgx.Tx, id int32) (v Advertiser, err error) {
	err = tx.QueryRow(c.ctx, selectAdvertiser, id).Scan(&v.ID, &v.Name, &v.Timezone, &v.Currency, &v.Status)
	return v, err
}

// ownAdvertiser answers 404 for a missing advertiser and for one of others.
func (c *call) ownAdvertiser(tx pgx.Tx, id int32) error {
	if !c.who.Owns(id) {
		return notFound
	}
	_, err := readAdvertiser(c, tx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return notFound
	}
	return err
}

func (a *api) getAdvertiser(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	if !c.who.Owns(id) {
		return notFound
	}
	var got Advertiser
	err = a.snapshot(c, func(tx pgx.Tx) error {
		got, err = readAdvertiser(c, tx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return notFound
		}
		return err
	})
	if err != nil {
		return err
	}
	return a.answer(c, got)
}

// topUp is the work of billing, stage 4 (decision 017, 7).
func (a *api) topUp(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	if err := a.snapshot(c, func(tx pgx.Tx) error { return c.ownAdvertiser(tx, id) }); err != nil {
		return err
	}
	return &Problem{Status: 501, Detail: "top-ups come with stage 4"}
}

// stats is the work of analytics, stage 3 (decision 017, 7).
func (a *api) stats(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	err = a.snapshot(c, func(tx pgx.Tx) error {
		rec, err := catalog.Get(c.ctx, tx, id)
		return c.ownCampaign(&rec, err)
	})
	if err != nil {
		return err
	}
	return &Problem{Status: 501, Detail: "reports come with stage 3"}
}
