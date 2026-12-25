package api

import (
	"encoding/json/v2"

	"github.com/jackc/pgx/v5"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/services/control/internal/journal"
)

type killSwitchRequest struct {
	On *bool `json:"on"`
}

// KillSwitch is the state of the stop of all bids.
type KillSwitch struct {
	On      bool  `json:"on"`
	Version int64 `json:"version"`
}

// killSwitch asks for no If-Match: an emergency must not meet a 412. Each call
// writes a new version, also for the state it has: an operator may send it
// again.
func (a *api) killSwitch(c *call) error {
	var req killSwitchRequest
	if err := a.read(c, &req); err != nil {
		return err
	}
	if req.On == nil {
		return unprocessable("on: want true or false")
	}
	state := KillSwitch{On: *req.On}
	err := a.tx(c, func(tx pgx.Tx) error {
		// The upsert holds the row to the commit, so the messages follow the
		// versions.
		err := tx.QueryRow(c.ctx, `INSERT INTO kill_switch AS k (engaged, version) VALUES ($1, 1)
ON CONFLICT (id) DO UPDATE SET engaged = excluded.engaged, version = k.version + 1, updated_at = now()
RETURNING version`, state.On).Scan(&state.Version)
		if err != nil {
			return err
		}
		after, err := json.Marshal(&state)
		if err != nil {
			return err
		}
		if err := journal.Audit(c.ctx, tx, journal.Entry{
			KeyID: &c.who.KeyID, Action: "set", Entity: "kill_switch", EntityID: 1, After: after,
		}); err != nil {
			return err
		}
		return journal.KillSwitch(c.ctx, tx, &dspv1.KillSwitch{On: state.On, Version: uint64(state.Version)})
	})
	if err != nil {
		return err
	}
	return a.answer(c, state)
}
