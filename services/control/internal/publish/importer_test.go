package publish_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/importer"
)

// importing serves ControlAdmin over the loopback.
func importing(t *testing.T, pool *pgxpool.Pool, batch int) dspv1.ControlAdminClient {
	t.Helper()
	server, err := importer.New(importer.Options{
		Pool: pool, ExchangeIDs: []uint32{1}, Currency: "RUB", Batch: batch, MaxTargetingBytes: 65536, IdleTimeout: time.Minute,
		Errors: obs.NewThrottle(slog.New(slog.DiscardHandler)),
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	dspv1.RegisterControlAdminServer(g, server)
	done := make(chan error, 1)
	go func() { done <- g.Serve(listener) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		g.Stop()
		if err := <-done; err != nil {
			t.Errorf("grpc server: %v", err)
		}
	})
	return dspv1.NewControlAdminClient(conn)
}

func send(t *testing.T, client dspv1.ControlAdminClient, campaigns ...*dspv1.Campaign) (*dspv1.ImportSummary, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	stream, err := client.ImportCampaigns(ctx)
	if err != nil {
		return nil, err
	}
	for _, c := range campaigns {
		if err := stream.Send(c); err == io.EOF { // the server has answered
			break
		} else if err != nil {
			return nil, err
		}
	}
	return stream.CloseAndRecv()
}

// imported is a campaign as lab sends it.
func imported(id, advertiser uint32) *dspv1.Campaign {
	return &dspv1.Campaign{
		Id: id, AdvertiserId: advertiser, Active: true, Goal: dspv1.Goal_GOAL_CPM, GoalPriceMicros: 100_000_000,
		MaxBidMicros: 1_000_000, DailyBudgetMicros: 5_000_000, StartsMs: 1_600_000_000_000,
		Timezone: "Asia/Tokyo", Targeting: &dspv1.Targeting{Regions: []string{"RU"}, ExchangeIds: []uint32{1}},
		Creatives: []*dspv1.Creative{{
			Id: id * 10, Width: 300, Height: 250, ImageUrl: "https://cdn.example/a.jpg",
			LandingUrl: "https://adv.example/", Adomain: "adv.example",
		}},
	}
}

func (s *stand) stored(id uint32) *dspv1.Campaign {
	s.t.Helper()
	rec, err := catalog.Get(s.t.Context(), s.pool, int32(id))
	if err != nil {
		s.t.Fatal(err)
	}
	return rec.Proto()
}

func same(t *testing.T, got, want *dspv1.Campaign, version uint64) {
	t.Helper()
	w := proto.CloneOf(want)
	w.Version = version
	if !proto.Equal(got, w) {
		t.Errorf("stored %v\nwant %v", got, w)
	}
}

func TestImport(t *testing.T) {
	s := newStand(t)
	log := follow(t, s.from)
	p := s.publisher()
	client := importing(t, s.pool, 2)
	all := []*dspv1.Campaign{imported(500, 90), imported(501, 90), imported(7, 91), imported(800, 92), imported(801, 92)}
	all[2].Active = false

	got, err := send(t, client, all...)
	if err != nil {
		t.Fatal(err)
	}
	if got.Imported != 5 || got.LastUpdateId != 5 || s.lastID() != 5 {
		t.Fatalf("%v", got)
	}
	for _, c := range all {
		same(t, s.stored(c.Id), c, 1)
	}
	wait(t, "watermark", func() bool { return p.watermark() >= int64(got.LastUpdateId) })
	for _, c := range all {
		wait(t, "message", func() bool { return log.has(int32(c.Id), 1) })
	}
	if n := s.count("SELECT count(*) FROM advertiser WHERE id IN (90, 91, 92) AND timezone = 'Asia/Tokyo' AND currency = 'RUB'"); n != 3 {
		t.Errorf("%d advertisers", n)
	}
	if n := s.count("SELECT count(*) FROM audit_log WHERE entity IN ('advertiser', 'campaign') AND api_key_id IS NULL"); n != 8 {
		t.Errorf("%d records of audit", n)
	}

	// The numbers given out after the import are free.
	adv := s.advertiser()
	c := s.live(s.campaign(adv))
	if adv <= 92 || c.ID <= 801 || c.Creatives[0].ID <= 8010 {
		t.Errorf("numbers %d, %d, %d", adv, c.ID, c.Creatives[0].ID)
	}

	// The same again: nothing changes, nothing is sent.
	last := uint64(s.lastID())
	got, err = send(t, client, all...)
	if err != nil {
		t.Fatal(err)
	}
	if got.Imported != 0 || got.LastUpdateId != last || uint64(s.lastID()) != last {
		t.Errorf("repeat %v, the last number was %d", got, last)
	}
	if n := s.count("SELECT count(*) FROM audit_log WHERE action = 'update' AND entity_id < 802"); n != 0 {
		t.Errorf("%d records of audit of updates", n)
	}

	// Changes: a value, a stop, another creative instead of the old one.
	all[0].MaxBidMicros = 2_000_000
	all[1].Active = false
	all[3].Creatives[0].Id = 9999
	got, err = send(t, client, all...)
	if err != nil {
		t.Fatal(err)
	}
	if got.Imported != 3 || got.LastUpdateId != last+3 {
		t.Fatalf("%v", got)
	}
	for _, i := range []int{0, 1, 3} {
		same(t, s.stored(all[i].Id), all[i], 2)
	}
	same(t, s.stored(all[4].Id), all[4], 1)
	if n := s.count("SELECT count(*) FROM campaign WHERE id = 501 AND status = 'paused'"); n != 1 {
		t.Error("the stopped campaign is not paused")
	}
	if n := s.count("SELECT count(*) FROM creative WHERE id = 8000 AND moderation = 'rejected'"); n != 1 {
		t.Error("the replaced creative is not rejected")
	}
	// The message is what GET shows.
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })
	wait(t, "version 2", func() bool { return log.has(800, 2) })
	for _, m := range log.all() {
		if u := m.update.GetUpsert(); u.GetId() == 800 && u.Version == 2 && !proto.Equal(u, s.stored(800)) {
			t.Errorf("message %v\nstored %v", u, s.stored(800))
		}
	}
	// And the trail keeps both sides of a change.
	var before, after string
	if err := s.pool.QueryRow(t.Context(), `SELECT before::text, after::text FROM audit_log
WHERE entity = 'campaign' AND entity_id = 500 AND action = 'update'`).Scan(&before, &after); err != nil {
		t.Fatal(err)
	}
	var b, a catalog.Campaign
	if err := json.Unmarshal([]byte(before), &b); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(after), &a); err != nil {
		t.Fatal(err)
	}
	if seen := s.get(500); b.MaxBidMicros != 1_000_000 || b.Version != 1 || a.MaxBidMicros != seen.MaxBidMicros || a.Version != seen.Version {
		t.Errorf("before %s\nafter %s", before, after)
	}
}

func TestImportRefuses(t *testing.T) {
	s := newStand(t)
	client := importing(t, s.pool, 100)
	if _, err := send(t, client, imported(1, 1), imported(2, 1)); err != nil {
		t.Fatal(err)
	}
	s.exec("UPDATE campaign SET status = 'archived' WHERE id = 2")
	s.exec("UPDATE advertiser SET status = 'active'")
	rows := s.count("SELECT count(*) FROM audit_log")

	with := func(change func(*dspv1.Campaign)) *dspv1.Campaign {
		c := imported(3, 1)
		change(c)
		return c
	}
	many := func(n int) []*dspv1.Creative {
		var out []*dspv1.Creative
		for i := range n {
			c := proto.CloneOf(imported(3, 1).Creatives[0])
			c.Id = uint32(1000 + i)
			out = append(out, c)
		}
		return out
	}
	const invalid, failed = codes.InvalidArgument, codes.FailedPrecondition
	for name, tt := range map[string]struct {
		code      codes.Code
		text      string
		campaigns []*dspv1.Campaign
	}{
		"no id":         {invalid, "id", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Id = 0 })}},
		"huge id":       {invalid, "id", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Id = 1<<31 - 1 })}},
		"no advertiser": {invalid, "advertiser_id", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.AdvertiserId = 0 })}},
		"goal":          {invalid, "goal", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Goal = 0 })}},
		"goal price":    {invalid, "goal_price_micros", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.GoalPriceMicros = catalog.MaxPriceMicros + 1 })}},
		"max bid":       {invalid, "max_bid_micros", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.MaxBidMicros = catalog.MaxPriceMicros + 1 })}},
		"negative bid":  {invalid, "max_bid_micros", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.MaxBidMicros = -1 })}},
		"budget":        {invalid, "daily_budget_micros", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.DailyBudgetMicros = 0 })}},
		"total":         {invalid, "total_budget_micros", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.TotalBudgetMicros = -5 })}},
		"no start":      {invalid, "starts_at", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.StartsMs = 0 })}},
		"end":           {invalid, "ends_at", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.EndsMs = c.StartsMs })}},
		"half a cap":    {invalid, "freq_count", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.FreqCount = 1 })}},
		"huge cap":      {invalid, "freq_count", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.FreqCount, c.FreqHours = 1<<32-1, 24 })}},
		"timezone":      {invalid, "timezone", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Timezone = "Local" })}},
		"other zone":    {invalid, "timezone", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Timezone = "UTC" })}},
		"two zones of a new one": {invalid, "timezone", []*dspv1.Campaign{imported(3, 5),
			with(func(c *dspv1.Campaign) { c.Id, c.AdvertiserId, c.Timezone, c.Creatives = 4, 5, "UTC", nil })}},
		"exchange": {invalid, "exchange", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Targeting.ExchangeIds = []uint32{9} })}},
		"segment":  {invalid, "segment", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Targeting.SegmentsAny = []uint32{9} })}},
		"huge targeting": {invalid, "targeting", []*dspv1.Campaign{with(func(c *dspv1.Campaign) {
			for i := range 4000 {
				c.Targeting.DomainsDeny = append(c.Targeting.DomainsDeny, fmt.Sprintf("site%06d.example", i))
			}
		})}},
		"creative":      {invalid, "image_url", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Creatives[0].ImageUrl = "http://x" })}},
		"creative id":   {invalid, "creative id", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Creatives[0].Id = 0 })}},
		"101 creatives": {invalid, "creatives", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Creatives = many(101) })}},
		"twice":         {invalid, "twice", []*dspv1.Campaign{imported(3, 1), imported(3, 1)}},
		"creative twice": {invalid, "twice", []*dspv1.Campaign{imported(3, 1),
			with(func(c *dspv1.Campaign) { c.Id = 4 })}},
		"creative of another": {invalid, "taken", []*dspv1.Campaign{with(func(c *dspv1.Campaign) { c.Creatives[0].Id = 10 })}},
		"another advertiser":  {invalid, "advertiser_id", []*dspv1.Campaign{imported(1, 6)}},
		"archived":            {failed, "archived", []*dspv1.Campaign{imported(2, 1)}},
	} {
		_, err := send(t, client, tt.campaigns...)
		if status.Code(err) != tt.code || !strings.Contains(status.Convert(err).Message(), tt.text) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := s.count("SELECT count(*) FROM audit_log"); n != rows {
		t.Errorf("%d records written by refused imports", n-rows)
	}
	if n := s.count("SELECT count(*) FROM campaign"); n != 2 {
		t.Errorf("%d campaigns", n)
	}
}

// At most 100 creatives with the rejected ones, as in the API.
func TestImportLimitsCreativesWithTheRejected(t *testing.T) {
	s := newStand(t)
	client := importing(t, s.pool, 10)
	c := imported(1, 1)
	creative := c.Creatives[0]
	round := func(from int) error {
		c.Creatives = nil
		for i := range 60 {
			v := proto.CloneOf(creative)
			v.Id = uint32(from + i)
			c.Creatives = append(c.Creatives, v)
		}
		_, err := send(t, client, c)
		return err
	}
	if err := round(1); err != nil {
		t.Fatal(err)
	}
	if err := round(1000); status.Code(err) != codes.InvalidArgument {
		t.Errorf("%v", err)
	}
	if n := s.count("SELECT count(*) FROM creative"); n != 60 {
		t.Errorf("%d creatives", n)
	}
}

// A batch is one transaction: the earlier batches stay, the refused one leaves
// nothing.
func TestImportByBatches(t *testing.T) {
	s := newStand(t)
	client := importing(t, s.pool, 2)
	bad := imported(4, 1)
	bad.MaxBidMicros = 0
	_, err := send(t, client, imported(1, 1), imported(2, 1), imported(3, 1), bad)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	var ids []string
	for _, id := range []int{1, 2, 3, 4} {
		if s.count("SELECT count(*) FROM campaign WHERE id = $1", id) == 1 {
			ids = append(ids, fmt.Sprint(id))
		}
	}
	if !slices.Equal(ids, []string{"1", "2"}) {
		t.Errorf("campaigns %v", ids)
	}
	got, err := send(t, client)
	if err != nil || got.Imported != 0 || got.LastUpdateId != 2 {
		t.Errorf("an empty stream: %v %v", got, err)
	}
}

// Changes by the API while an import runs: no deadlock, no lost change.
func TestImportBesideTheAPI(t *testing.T) {
	s := newStand(t)
	p := s.publisher()
	log := follow(t, s.from)
	client := importing(t, s.pool, 5)
	if _, err := send(t, client, imported(1, 1)); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var all []*dspv1.Campaign
		// The largest number first: the API then gives out numbers above those
		// of the import, not numbers that the import brings later.
		for i := range 200 {
			all = append(all, imported(uint32(1199-i), uint32(100+i%7)))
		}
		if _, err := send(t, client, all...); err != nil {
			t.Error(err)
		}
	}()
	last := s.get(1)
	for range 20 {
		last = s.post(last, "pause")
		last = s.post(last, "resume")
		s.live(s.campaign(s.advertiser()))
	}
	<-done
	wait(t, "watermark", func() bool { return p.watermark() == s.lastID() })
	wait(t, "the last change", func() bool { return log.has(1, uint64(last.Version)) })
	log.ordered(1, last.Version)
}

func TestImportWithoutTheDatabase(t *testing.T) {
	s := newStand(t)
	way := newProxy(t)
	cfg := s.cfg
	cfg.Addr = way.listener.Addr().String()
	pool, err := db.Open(t.Context(), cfg, dbPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	way.cut()
	client := importing(t, pool, 5)
	for name, campaigns := range map[string][]*dspv1.Campaign{"a batch": {imported(1, 1)}, "empty": nil} {
		if _, err := send(t, client, campaigns...); status.Code(err) != codes.Unavailable {
			t.Errorf("%s: %v", name, err)
		}
	}
}
