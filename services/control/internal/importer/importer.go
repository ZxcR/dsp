// Package importer is ControlAdmin.ImportCampaigns (TZ 6.2, decision 017, 5):
// campaigns with numbers of their own, written in batches of one transaction,
// with the same checks as the API and the same records of audit_log and outbox.
package importer

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/journal"
)

const (
	batchTimeout = time.Minute
	// maxID leaves the sequences a number to give out after an import.
	maxID = math.MaxInt32 - 1
)

// Options of a Server.
type Options struct {
	Pool        *pgxpool.Pool
	ExchangeIDs []uint32 // of configs/exchanges.yaml
	Currency    string   // of an advertiser the import creates
	Batch       int      // control.import_batch
	// MaxTargetingBytes bounds the targeting of a campaign as JSON, as the limit
	// of a body does in the API (control.max_body_bytes): it keeps the message
	// of a campaign below what Kafka takes.
	MaxTargetingBytes int64
	// IdleTimeout ends an import whose client sends nothing for so long. The
	// time of writing a batch does not count.
	IdleTimeout time.Duration
	Errors      *obs.Throttle
}

// Server is the service ControlAdmin.
type Server struct {
	dspv1.UnimplementedControlAdminServer
	Options
}

// New checks the options.
func New(o Options) (*Server, error) {
	if o.Pool == nil || o.Errors == nil || o.Batch < 1 || o.Currency == "" || o.MaxTargetingBytes < 1 || o.IdleTimeout <= 0 {
		return nil, errors.New("importer: an option is not set")
	}
	return &Server{Options: o}, nil
}

// entry is one campaign of the stream that passed the checks of its own.
type entry struct {
	id, advertiser int32
	timezone       string
	active         bool
	fields         catalog.Fields
	creatives      []catalog.Creative // all approved
}

// seen holds the numbers met in a stream, so that no campaign or creative comes twice.
type seen struct{ campaigns, creatives map[uint32]bool }

// ImportCampaigns writes the campaigns of the stream. A batch is one
// transaction: after an error the earlier batches stay.
func (s *Server) ImportCampaigns(stream grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]) error {
	ctx := stream.Context()
	known := seen{map[uint32]bool{}, map[uint32]bool{}}
	batch := make([]entry, 0, s.Batch)
	imported := 0
	flush := func() error {
		n, err := s.write(ctx, batch)
		imported, batch = imported+n, batch[:0]
		return err
	}
	messages := receive(stream)
	idle := time.NewTimer(s.IdleTimeout)
	defer idle.Stop()
	for {
		var got received
		idle.Reset(s.IdleTimeout)
		select {
		case got = <-messages:
		case <-ctx.Done(): // the receiver may have dropped what Recv said
			return status.FromContextError(ctx.Err()).Err()
		case <-idle.C:
			return status.Errorf(codes.DeadlineExceeded, "no campaign for %v", s.IdleTimeout)
		}
		if got.panicked != nil {
			panic(got.panicked) // where the server recovers it
		}
		m, err := got.campaign, got.err
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		e, err := s.parse(m, known)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "campaign %d: %v", m.GetId(), err)
		}
		batch = append(batch, e)
		if len(batch) == s.Batch {
			if err := flush(); err != nil {
				return s.fail(err)
			}
		}
	}
	if len(batch) > 0 {
		if err := flush(); err != nil {
			return s.fail(err)
		}
	}
	// The last number of outbox given out, whether or not this import wrote
	// anything: what to wait for in control_outbox_published_id.
	var last int64
	queryCtx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	if err := s.Pool.QueryRow(queryCtx, "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM outbox_id_seq").
		Scan(&last); err != nil {
		return s.fail(db.Step("read the last number of outbox", err))
	}
	return stream.SendAndClose(&dspv1.ImportSummary{Imported: uint32(imported), LastUpdateId: uint64(last)})
}

// received is what one Recv of a stream gave.
type received struct {
	campaign *dspv1.Campaign
	err      error
	panicked any
}

// receive reads the stream in a goroutine of its own, so that the handler can
// stop waiting: nothing else ends a Recv before the handler returns. The
// goroutine ends with the stream, at the latest once the handler has returned.
func receive(stream grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]) <-chan received {
	messages := make(chan received)
	ctx := stream.Context()
	send := func(r received) bool {
		select {
		case messages <- r:
			return true
		case <-ctx.Done():
			return false
		}
	}
	go func() {
		defer func() {
			if p := recover(); p != nil {
				send(received{panicked: p})
			}
		}()
		for {
			m, err := stream.Recv()
			if !send(received{campaign: m, err: err}) || err != nil {
				return
			}
		}
	}()
	return messages
}

// refused is a campaign that does not fit what the database holds.
type refused struct {
	code   codes.Code
	id     int32
	reason string
}

func (e *refused) Error() string { return fmt.Sprintf("campaign %d: %s", e.id, e.reason) }

func (s *Server) fail(err error) error {
	var no *refused
	if errors.As(err, &no) {
		return status.Error(no.code, no.Error())
	}
	s.Errors.Error("cannot import campaigns", "cause", db.Cause(err))
	if db.Unavailable(err) {
		return status.Error(codes.Unavailable, "the database is unavailable")
	}
	return status.Error(codes.Internal, "cannot import")
}

func number(field string, v uint32) (int32, error) {
	if v < 1 || v > maxID {
		return 0, fmt.Errorf("%s: want from 1 to %d", field, maxID)
	}
	return int32(v), nil
}

func name(id int32) string { return fmt.Sprintf("campaign %d", id) }

// parse checks a message by the rules of the API. Its texts quote no values.
func (s *Server) parse(m *dspv1.Campaign, known seen) (e entry, err error) {
	if e.id, err = number("id", m.GetId()); err != nil {
		return e, err
	}
	if known.campaigns[m.GetId()] {
		return e, errors.New("id: the campaign is twice in the stream")
	}
	known.campaigns[m.GetId()] = true
	if e.advertiser, err = number("advertiser_id", m.GetAdvertiserId()); err != nil {
		return e, err
	}
	e.timezone, e.active = m.GetTimezone(), m.GetActive()
	if err := catalog.CheckTimezone(e.timezone); err != nil {
		return e, err
	}

	t := m.GetTargeting()
	f := &e.fields
	*f = catalog.Fields{
		Name:            name(e.id),
		GoalPriceMicros: m.GetGoalPriceMicros(), MaxBidMicros: m.GetMaxBidMicros(),
		DailyBudgetMicros: m.GetDailyBudgetMicros(), Pacing: catalog.PacingEven,
		Targeting: catalog.Targeting{
			Regions: t.GetRegions(), DeviceTypes: t.GetDeviceTypes(), OS: t.GetOs(), Languages: t.GetLanguages(),
			IABCategories: t.GetIabCategories(), ExchangeIDs: t.GetExchangeIds(), Hours: t.GetHours(),
			DomainsAllow: t.GetDomainsAllow(), DomainsDeny: t.GetDomainsDeny(),
			SegmentsAny: t.GetSegmentsAny(), SegmentsNone: t.GetSegmentsNone(),
		},
	}
	switch m.GetGoal() {
	case dspv1.Goal_GOAL_CPM:
		f.Goal = "cpm"
	case dspv1.Goal_GOAL_CPC:
		f.Goal = "cpc"
	case dspv1.Goal_GOAL_CPA:
		f.Goal = "cpa"
	}
	if m.GetPacingAsap() {
		f.Pacing = catalog.PacingAsap
	}
	if v := m.GetTotalBudgetMicros(); v != 0 {
		f.TotalBudgetMicros = &v
	}
	if m.GetStartsMs() != 0 {
		f.StartsAt = time.UnixMilli(m.GetStartsMs()).UTC()
	}
	if v := m.GetEndsMs(); v != 0 {
		end := time.UnixMilli(v).UTC()
		f.EndsAt = &end
	}
	// A number too large for the column stays too large for the check.
	small := func(v uint32) *int32 {
		if v == 0 {
			return nil
		}
		n := int32(min(v, math.MaxInt32))
		return &n
	}
	f.FreqCount, f.FreqHours = small(m.GetFreqCount()), small(m.GetFreqHours())
	f.Normalize()
	if err := f.Validate(s.ExchangeIDs); err != nil {
		return e, err
	}

	targeting, err := json.Marshal(&f.Targeting)
	if err != nil {
		return e, errors.New("targeting: cannot be written as JSON")
	}
	if int64(len(targeting)) > s.MaxTargetingBytes {
		return e, fmt.Errorf("targeting: want at most %d bytes as JSON", s.MaxTargetingBytes)
	}

	if len(m.GetCreatives()) > catalog.MaxCreatives {
		return e, fmt.Errorf("creatives: want at most %d", catalog.MaxCreatives)
	}
	for _, c := range m.GetCreatives() {
		id, err := number("creative id", c.GetId())
		if err != nil {
			return e, err
		}
		if known.creatives[c.GetId()] {
			return e, errors.New("creative id: the creative is twice in the stream")
		}
		known.creatives[c.GetId()] = true
		v := catalog.Creative{
			ID: id, CampaignID: e.id, Moderation: catalog.Approved,
			CreativeFields: catalog.CreativeFields{
				Width: int32(min(c.GetWidth(), math.MaxInt32)), Height: int32(min(c.GetHeight(), math.MaxInt32)),
				ImageURL: c.GetImageUrl(), LandingURL: c.GetLandingUrl(), ADomain: c.GetAdomain(),
				IABCategories: c.GetIabCategories(), ERID: c.GetErid(),
			},
		}
		v.Normalize()
		if err := v.Validate(); err != nil {
			return e, err
		}
		e.creatives = append(e.creatives, v)
	}
	slices.SortFunc(e.creatives, func(a, b catalog.Creative) int { return int(a.ID) - int(b.ID) })
	return e, nil
}

// queue collects the statements of a transaction, to send them in one exchange.
type queue struct{ pgx.Batch }

func (q *queue) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	q.Queue(sql, args...)
	return pgconn.CommandTag{}, nil
}

// write saves one batch and returns how many campaigns changed.
func (s *Server) write(ctx context.Context, batch []entry) (changed int, err error) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		changed = 0
		// No one else takes numbers or changes campaigns until the commit: the
		// sequences can be moved safely, and the records of outbox of one
		// campaign follow its versions. Readers go on. The order is the one in
		// which the API takes these tables.
		if _, err := tx.Exec(ctx, "LOCK TABLE campaign, creative, advertiser IN EXCLUSIVE MODE"); err != nil {
			return db.Step("lock the tables", err)
		}
		var q queue
		advertisers, err := s.advertisers(ctx, tx, &q, batch)
		if err != nil {
			return err
		}
		ids := make([]int32, len(batch))
		var creativeIDs []int32
		for i := range batch {
			ids[i] = batch[i].id
			for _, c := range batch[i].creatives {
				creativeIDs = append(creativeIDs, c.ID)
			}
		}
		records, err := catalog.Load(ctx, tx, ids)
		if err != nil {
			return err
		}
		current := make(map[int32]*catalog.Record, len(records))
		for i := range records {
			current[records[i].ID] = &records[i]
		}
		if err := owners(ctx, tx, batch, creativeIDs); err != nil {
			return err
		}
		for i := range batch {
			e := &batch[i]
			did, err := s.campaign(ctx, tx, &q, e, advertisers[e.advertiser], current[e.id])
			if err != nil {
				return err
			}
			if did {
				changed++
			}
		}
		if err := tx.SendBatch(ctx, &q.Batch).Close(); err != nil {
			return db.Step("write the batch", err)
		}
		var maxAdvertiser int32
		for i := range batch {
			maxAdvertiser = max(maxAdvertiser, batch[i].advertiser)
		}
		for _, seq := range []struct {
			name string
			used int32
		}{
			{"advertiser_id_seq", maxAdvertiser},
			{"campaign_id_seq", slices.Max(ids)},
			{"creative_id_seq", slices.Max(append(creativeIDs, 0))},
		} {
			if seq.used == 0 {
				continue
			}
			if _, err := tx.Exec(ctx, "SELECT setval($1::text::regclass, $2) FROM "+seq.name+
				" WHERE NOT is_called OR last_value < $2", seq.name, int64(seq.used)); err != nil {
				return db.Step("move a sequence", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return changed, nil
}

type advertiser struct{ timezone, status string }

// advertisers reads the advertisers of the batch and adds the missing ones.
func (s *Server) advertisers(ctx context.Context, tx pgx.Tx, q *queue, batch []entry) (map[int32]advertiser, error) {
	ids := make([]int32, len(batch))
	for i := range batch {
		ids[i] = batch[i].advertiser
	}
	rows, err := tx.Query(ctx, "SELECT id, timezone, status FROM advertiser WHERE id = ANY($1)", ids)
	if err != nil {
		return nil, db.Step("read advertisers", err)
	}
	found := map[int32]advertiser{}
	var id int32
	var a advertiser
	if _, err := pgx.ForEachRow(rows, []any{&id, &a.timezone, &a.status}, func() error {
		found[id] = a
		return nil
	}); err != nil {
		return nil, db.Step("read advertisers", err)
	}
	for i := range batch {
		e := &batch[i]
		a, ok := found[e.advertiser]
		if !ok {
			a = advertiser{e.timezone, "active"}
			found[e.advertiser] = a
			label := fmt.Sprintf("advertiser %d", e.advertiser)
			q.Queue(`INSERT INTO advertiser (id, name, timezone, currency) OVERRIDING SYSTEM VALUE
VALUES ($1, $2, $3, $4)`, e.advertiser, label, e.timezone, s.Currency)
			after, err := json.Marshal(map[string]any{
				"id": e.advertiser, "name": label, "timezone": e.timezone, "currency": s.Currency, "status": a.status,
			}, json.Deterministic(true))
			if err != nil {
				return nil, db.Step("advertiser", err)
			}
			if err := journal.Audit(ctx, q, journal.Entry{
				Action: "import", Entity: "advertiser", EntityID: int64(e.advertiser), After: after,
			}); err != nil {
				return nil, err
			}
		}
		if a.timezone != e.timezone {
			return nil, &refused{codes.InvalidArgument, e.id, "timezone: the advertiser has another one"}
		}
	}
	return found, nil
}

// owners checks that no creative of the batch belongs to another campaign.
func owners(ctx context.Context, tx pgx.Tx, batch []entry, creativeIDs []int32) error {
	rows, err := tx.Query(ctx, "SELECT id, campaign_id FROM creative WHERE id = ANY($1)", creativeIDs)
	if err != nil {
		return db.Step("read creatives", err)
	}
	owner := map[int32]int32{}
	var id, campaign int32
	if _, err := pgx.ForEachRow(rows, []any{&id, &campaign}, func() error {
		owner[id] = campaign
		return nil
	}); err != nil {
		return db.Step("read creatives", err)
	}
	for i := range batch {
		for _, c := range batch[i].creatives {
			if other, ok := owner[c.ID]; ok && other != batch[i].id {
				return &refused{codes.InvalidArgument, batch[i].id, "creative id: taken by another campaign"}
			}
		}
	}
	return nil
}

// campaign queues what one campaign of the batch changes. old is nil for a new
// one.
func (s *Server) campaign(ctx context.Context, tx pgx.Tx, q *queue, e *entry, adv advertiser,
	old *catalog.Record,
) (bool, error) {
	want := catalog.Record{
		Campaign: catalog.Campaign{
			ID: e.id, AdvertiserID: e.advertiser, Status: catalog.Paused, Version: 1,
			Fields: e.fields, Creatives: slices.Clone(e.creatives),
		},
		Timezone: adv.timezone, AdvertiserStatus: adv.status,
	}
	if e.active {
		want.Status = catalog.Active
	}
	var before []byte
	approved := map[int32]bool{}
	for _, c := range e.creatives {
		approved[c.ID] = true
	}
	if old != nil {
		if old.AdvertiserID != e.advertiser {
			return false, &refused{codes.InvalidArgument, e.id, "advertiser_id: the campaign has another one"}
		}
		want.Name, want.Version = old.Name, old.Version
		// An inactive campaign stays as it is unless it was active.
		if !e.active && old.Status != catalog.Active {
			want.Status = old.Status
		}
		// The others stay: what was approved and is not in the message is
		// rejected, nothing is deleted.
		for _, c := range old.Creatives {
			if !approved[c.ID] {
				if c.Moderation == catalog.Approved {
					c.Moderation = catalog.Rejected
				}
				want.Creatives = append(want.Creatives, c)
			}
		}
		if want.Status == old.Status && proto.Equal(want.Proto(), old.Proto()) {
			return false, nil
		}
		if old.Status == catalog.Archived {
			return false, &refused{codes.FailedPrecondition, e.id, "the campaign is archived"}
		}
		if len(want.Creatives) > catalog.MaxCreatives {
			return false, &refused{codes.InvalidArgument, e.id,
				fmt.Sprintf("creatives: want at most %d with the rejected ones", catalog.MaxCreatives)}
		}
		data, err := json.Marshal(&old.Campaign)
		if err != nil {
			return false, db.Step("campaign", err)
		}
		before = data
	}
	if err := catalog.CheckSegments(ctx, tx, e.advertiser, &e.fields.Targeting); err != nil {
		var wrong *catalog.Invalid
		if errors.As(err, &wrong) {
			return false, &refused{codes.InvalidArgument, e.id, wrong.Error()}
		}
		return false, err
	}

	f := &want.Fields
	targeting, err := json.Marshal(&f.Targeting)
	if err != nil {
		return false, db.Step("targeting", err)
	}
	args := []any{
		e.id, want.Status, f.Name, f.Goal, f.GoalPriceMicros, f.MaxBidMicros, f.DailyBudgetMicros,
		f.TotalBudgetMicros, f.Pacing, f.FreqCount, f.FreqHours, string(targeting), f.StartsAt, f.EndsAt,
	}
	action := "create"
	if old == nil {
		q.Queue(`INSERT INTO campaign (id, status, name, goal, goal_price_micros, max_bid_micros, daily_budget_micros,
    total_budget_micros, pacing, freq_count, freq_hours, targeting, starts_at, ends_at, advertiser_id)
OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
			append(args, e.advertiser)...)
	} else {
		action = "update"
		want.Version++
		q.Queue(`UPDATE campaign SET status = $2, name = $3, goal = $4, goal_price_micros = $5, max_bid_micros = $6,
    daily_budget_micros = $7, total_budget_micros = $8, pacing = $9, freq_count = $10, freq_hours = $11,
    targeting = $12, starts_at = $13, ends_at = $14, version = version + 1, updated_at = now() WHERE id = $1`,
			args...)
	}
	for _, c := range want.Creatives {
		if !approved[c.ID] {
			if c.Moderation == catalog.Rejected {
				q.Queue("UPDATE creative SET moderation = 'rejected' WHERE id = $1 AND moderation <> 'rejected'", c.ID)
			}
			continue
		}
		q.Queue(`INSERT INTO creative (id, campaign_id, width, height, image_url, landing_url, adomain, iab_categories,
    erid, moderation) OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, nullif($9, ''), 'approved')
ON CONFLICT (id) DO UPDATE SET width = excluded.width, height = excluded.height, image_url = excluded.image_url,
    landing_url = excluded.landing_url, adomain = excluded.adomain, iab_categories = excluded.iab_categories,
    erid = excluded.erid, moderation = 'approved'`,
			c.ID, c.CampaignID, c.Width, c.Height, c.ImageURL, c.LandingURL, c.ADomain, c.IABCategories, c.ERID)
	}
	slices.SortFunc(want.Creatives, func(a, b catalog.Creative) int { return int(a.ID) - int(b.ID) })
	if want.Creatives == nil {
		want.Creatives = []catalog.Creative{}
	}
	after, err := json.Marshal(&want.Campaign)
	if err != nil {
		return false, db.Step("campaign", err)
	}
	if err := journal.Audit(ctx, q, journal.Entry{
		Action: action, Entity: "campaign", EntityID: int64(e.id), Before: before, After: after,
	}); err != nil {
		return false, err
	}
	return true, journal.Campaign(ctx, q, want.Proto())
}
