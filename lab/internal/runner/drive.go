package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/rng"
)

// The work of the API during the load (TZ 7.3): edits by their schedule and one
// pause of the campaigns with the most bids.

const (
	// An edit sent later than editLag is behind its schedule; more than 1 of
	// 100 of them, or of failed ones, and the run is invalid. The numbers are
	// those of the generator (TZ 7.1).
	editLag = 5 * time.Millisecond
	// editsInflight bounds the edits that wait for control.
	editsInflight = 256
	// pausesAtOnce bounds the pauses that wait for control.
	pausesAtOnce = 32
)

type target struct {
	// busy lets one call about the campaign be made at a time. A channel, not a
	// mutex: it is held across a request.
	busy    chan struct{}
	version uint64
	// base is max_bid_micros of the import; an edit stays within 1 % of it, so
	// the market stays the same. now is what control holds.
	base, now int64
	paused    *record.PausedCampaign
}

type driver struct {
	api   *controlapi.Client
	x     exchangeClient
	clock func() time.Time
	cpu   func() (time.Duration, error)
	runID string

	// Edits run from measure to end.
	measure, end time.Time
	perSecond    int
	limitMicros  int64 // no edit goes above it
	pauseAt      time.Time
	pauses       int
	seed         uint64

	mu      sync.Mutex
	targets map[uint32]*target
	ids     []uint32 // those that edits draw from
	queue   []uint32 // paused ones that still wait for an edit
	edits   record.Edits
	answers []int64 // microseconds
	lags    []int64 // microseconds, of the edits that were sent
	pause   record.Pause
	out     record.Control
}

// prepareTargets reads the versions of the campaigns that are on. bids are the
// max_bid of the import by the number of the campaign, of those that are on.
func (d *driver) prepareTargets(ctx context.Context, bids map[uint32]int64) error {
	d.targets = map[uint32]*target{}
	cursor := ""
	for {
		items, next, err := d.api.List(ctx, "active", cursor)
		if err != nil {
			return err
		}
		for _, c := range items {
			if base, ok := bids[c.ID]; ok && c.Version > 0 {
				d.targets[c.ID] = &target{busy: make(chan struct{}, 1), version: c.Version, base: base, now: base}
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if len(d.targets) != len(bids) {
		return fmt.Errorf("control shows %d of the %d campaigns of the run as active", len(d.targets), len(bids))
	}
	for id, t := range d.targets {
		if low, high := d.bounds(t); high > low {
			d.ids = append(d.ids, id)
		}
	}
	slices.Sort(d.ids)
	if d.perSecond > 0 && len(d.ids) == 0 {
		return fmt.Errorf("no campaign can be edited by 1 %%")
	}
	return nil
}

func (d *driver) bounds(t *target) (low, high int64) {
	step := t.base / 100
	return t.base - step, max(t.base, min(t.base+step, d.limitMicros))
}

// run does the work until the end of the load or of ctx.
func (d *driver) run(ctx context.Context) {
	if !d.sleep(ctx, d.measure) {
		return
	}
	began, errBegan := d.cpuTime()
	var all sync.WaitGroup
	if d.pauses > 0 {
		all.Go(func() { d.doPause(ctx) })
	}
	d.doEdits(ctx)
	all.Wait()
	spent, errSpent := d.cpuTime()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.out.WindowS = max(min(d.clock().Sub(d.measure), d.end.Sub(d.measure)), 0).Seconds()
	if errBegan == nil && errSpent == nil {
		v := (spent - began).Seconds()
		d.out.CPUSeconds = &v
	}
}

func (d *driver) cpuTime() (time.Duration, error) {
	if d.cpu == nil {
		return 0, fmt.Errorf("not measured")
	}
	return d.cpu()
}

// sleep waits for the moment; false if ctx ends first.
func (d *driver) sleep(ctx context.Context, until time.Time) bool {
	if wait := until.Sub(d.clock()); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return false
		}
	}
	return ctx.Err() == nil
}

// doEdits is an open schedule: an edit is sent at its moment, whatever became
// of the ones before.
func (d *driver) doEdits(ctx context.Context) {
	if d.perSecond <= 0 {
		return
	}
	var all sync.WaitGroup
	defer all.Wait()
	inflight := make(chan struct{}, editsInflight)
	draw := rng.New(rng.Edit, d.seed)
	for k := 0; ; k++ {
		due := d.measure.Add(time.Duration(k) * time.Second / time.Duration(d.perSecond))
		if !due.Before(d.end) || !d.sleep(ctx, due) {
			return
		}
		// Both numbers are drawn for every slot: one seed, the same campaigns.
		id, value := d.ids[draw.IntN(len(d.ids))], draw.Uint64()
		d.mu.Lock()
		d.edits.Scheduled++
		queued := len(d.queue) > 0
		if queued {
			id, d.queue = d.queue[0], d.queue[1:]
		}
		d.mu.Unlock()
		select {
		case inflight <- struct{}{}:
		default:
			d.editFailed(id, queued, "too many edits wait for control")
			continue
		}
		all.Go(func() {
			defer func() { <-inflight }()
			d.edit(ctx, id, queued, value, due)
		})
	}
}

func (d *driver) editFailed(id uint32, queued bool, why string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.edits.Failed++
	if d.edits.Error == "" {
		d.edits.Error = why
	}
	if queued {
		d.queue = append(d.queue, id)
	}
}

func (d *driver) edit(ctx context.Context, id uint32, queued bool, value uint64, due time.Time) {
	t := d.targets[id]
	asked := d.clock()
	t.busy <- struct{}{}
	defer func() { <-t.busy }()
	waited := d.clock().Sub(asked)
	low, high := d.bounds(t)
	if high <= low {
		return // a paused campaign that cannot be edited: it was never drawn
	}
	micros := low + int64(value%uint64(high-low+1))
	if micros == t.now { // no change would not raise the version
		if micros < high {
			micros++
		} else {
			micros--
		}
	}
	sent := d.clock()
	got, conflict, err := d.changeAt(ctx, id, t, func(ctx context.Context, version uint64) (controlapi.Campaign, error) {
		return d.api.SetMaxBid(ctx, id, version, micros)
	})
	took := d.clock().Sub(sent)
	if err != nil && ctx.Err() != nil {
		// Cut off by the end of the load or an interrupt: not an error of control.
		d.mu.Lock()
		d.edits.Scheduled--
		d.mu.Unlock()
		return
	}
	lag := sent.Sub(due)
	d.mu.Lock()
	d.lags = append(d.lags, lag.Microseconds())
	d.edits.MaxWaitUs = max(d.edits.MaxWaitUs, waited.Microseconds())
	if lag > editLag {
		d.edits.Lagged++
		if lag-waited <= editLag {
			d.edits.LaggedByWait++
		}
	}
	if conflict {
		d.edits.Conflicts++
	}
	d.mu.Unlock()
	if err != nil {
		d.editFailed(id, queued, err.Error())
		return
	}
	t.version, t.now = got.Version, micros
	d.mu.Lock()
	defer d.mu.Unlock()
	d.edits.Done++
	d.answers = append(d.answers, took.Microseconds())
	if t.paused != nil {
		t.paused.EditsAfter++
	}
}

// changeAt calls with the known version and once more with a fresh one after
// 412. The caller holds t.busy.
func (d *driver) changeAt(ctx context.Context, id uint32, t *target,
	call func(context.Context, uint64) (controlapi.Campaign, error),
) (got controlapi.Campaign, conflict bool, err error) {
	got, err = call(ctx, t.version)
	if controlapi.Status(err) != http.StatusPreconditionFailed {
		return got, false, err
	}
	fresh, err := d.api.Campaign(ctx, id)
	if err != nil {
		return got, true, err
	}
	t.version = fresh.Version
	got, err = call(ctx, t.version)
	return got, true, err
}

func (d *driver) doPause(ctx context.Context) {
	if !d.pauseAt.Before(d.end) || !d.sleep(ctx, d.pauseAt) {
		return
	}
	top, err := d.topBids(ctx)
	if err != nil {
		d.mu.Lock()
		d.pause.Error = "самые активные кампании не прочитаны: " + err.Error()
		d.mu.Unlock()
		return
	}
	// The order of the list is fixed before the calls.
	list := make([]record.PausedCampaign, len(top))
	targets := make([]*target, len(top))
	d.mu.Lock()
	for i, c := range top {
		list[i].ID = c.Campaign
		t := d.targets[c.Campaign]
		if t == nil {
			// Not one of those that are on: its version is read. The map is not
			// changed: the edits read it.
			t = &target{busy: make(chan struct{}, 1)}
		}
		targets[i] = t
	}
	d.pause.Campaigns = list
	d.mu.Unlock()
	var all sync.WaitGroup
	defer all.Wait()
	slots := make(chan struct{}, pausesAtOnce)
	for i := range list {
		slots <- struct{}{}
		all.Go(func() {
			defer func() { <-slots }()
			d.pauseOne(ctx, targets[i], &d.pause.Campaigns[i])
		})
	}
}

func (d *driver) pauseOne(ctx context.Context, t *target, c *record.PausedCampaign) {
	t.busy <- struct{}{}
	defer func() { <-t.busy }()
	var err error
	if t.version == 0 {
		var fresh controlapi.Campaign
		if fresh, err = d.api.Campaign(ctx, c.ID); err == nil {
			t.version = fresh.Version
		}
	}
	var got controlapi.Campaign
	if err == nil {
		got, _, err = d.changeAt(ctx, c.ID, t, func(ctx context.Context, version uint64) (controlapi.Campaign, error) {
			return d.api.Pause(ctx, c.ID, version)
		})
	}
	ack := d.clock().UnixMicro()
	d.mu.Lock()
	defer d.mu.Unlock()
	if err != nil {
		c.Error = err.Error()
		return
	}
	t.version, t.paused, c.AckUs = got.Version, c, ack
	// The next slots of the schedule go to the paused campaigns: each is edited
	// after its pause, and an edit must not revive it.
	if d.perSecond > 0 && slices.Contains(d.ids, c.ID) {
		d.queue = append(d.queue, c.ID)
	}
}

func (d *driver) topBids(ctx context.Context) ([]exchange.Count, error) {
	out, err := decode[struct {
		RunID     string           `json:"run_id"`
		Campaigns []exchange.Count `json:"campaigns"`
	}](d.x.get(ctx, d.x.base+"/run/bids/top?n="+strconv.Itoa(d.pauses)))
	if err == nil && out.RunID != d.runID {
		err = fmt.Errorf("the exchange tells of run %s", out.RunID)
	}
	return out.Campaigns, err
}

// finish reads what the exchange saw of the paused campaigns and makes the
// record. The load is over and run has returned.
func (d *driver) finish(ctx context.Context, limit *float64) *record.Control {
	out := d.out
	if d.perSecond > 0 {
		e := d.edits
		e.PerSecond = d.perSecond
		slices.Sort(d.answers)
		slices.Sort(d.lags)
		e.P99Us = percentile(d.answers, 99)
		e.LagP50Us, e.LagP99Us, e.MaxLagUs = percentile(d.lags, 50), percentile(d.lags, 99), percentile(d.lags, 100)
		out.Edits = &e
	}
	if d.pauses <= 0 {
		return &out
	}
	p := d.pause
	p.Asked = d.pauses
	out.Pause = &p
	if len(p.Campaigns) == 0 || limit == nil {
		return &out
	}
	ids := make([]string, len(p.Campaigns))
	for i, c := range p.Campaigns {
		ids[i] = strconv.FormatUint(uint64(c.ID), 10)
	}
	data, err := d.x.get(ctx, d.x.base+"/run/bids?campaigns="+strings.Join(ids, ","))
	var bids exchange.Bids
	if err == nil {
		err = json.Unmarshal(data, &bids)
	}
	if err == nil && (bids.RunID != d.runID || len(bids.Campaigns) != len(p.Campaigns)) {
		err = fmt.Errorf("the exchange tells of run %s and %d campaigns", bids.RunID, len(bids.Campaigns))
	}
	if err != nil {
		p.Error = "ставки не прочитаны: " + err.Error()
		return &out
	}
	p.Read, p.LastSentUs, p.LastBidUs, p.InvalidSentUs = true, bids.LastSentUs, bids.LastBidUs, bids.InvalidSentUs
	limitUs := int64(math.Round(*limit * 1e6))
	first := int64(math.MaxInt64)
	for i := range p.Campaigns {
		countBids(&p.Campaigns[i], bids.Campaigns[i].Bids, limitUs)
		if ack := p.Campaigns[i].AckUs; ack > 0 {
			first = min(first, ack)
		}
	}
	for _, sent := range bids.UnansweredSentUs {
		if first < math.MaxInt64 && sent > first+limitUs {
			p.UnansweredAfter++
		}
	}
	return &out
}

// percentile is the value of rank ceil(n * p / 100) of the sorted values, 0
// without values.
func percentile(sorted []int64, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[max((len(sorted)*p+99)/100, 1)-1]
}

// countBids splits the bids of a campaign by the moment of its pause.
func countBids(c *record.PausedCampaign, bids []exchange.BidAt, limitUs int64) {
	if c.AckUs <= 0 {
		return
	}
	first := int64(math.MaxInt64)
	for _, b := range bids {
		c.LastBidUs = max(c.LastBidUs, b.SentUs)
		switch {
		case b.SentUs < c.AckUs:
			c.BidsBefore++
		case b.SentUs <= c.AckUs+limitUs:
			c.BidsWithin++
		default:
			c.BidsAfter++
			if b.SentUs < first {
				first, c.LateBidID = b.SentUs, b.ID
			}
		}
	}
}
