package exchange

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"dsp-lab/lab/internal/answer"
	"dsp-lab/lab/internal/auction"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/pool"
	"dsp-lab/lab/internal/schedule"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/truth"
)

const (
	// waitLimit is how long an answer is awaited (TZ 7.1).
	waitLimit = 5 * time.Second
	// lagLimit: a request sent later than this is behind the schedule.
	lagLimit = 5 * time.Millisecond
	// maxInflight bounds the memory of the exchange when the bidder hangs: the
	// container has 1 GB. Measured on the stand (steady 2000 requests a second,
	// the bidder paused for 20 s) a request that waits on a connection of its own
	// costs about 100 KB: at 10 153 of them the container was at its limit with
	// 337 MB of heap, 383 MB of stacks (46 558 goroutines), 137 MB of kernel
	// memory and 132 MB of sockets. With this bound the peak is to stay under
	// about 850 MB. It is no limit of a working run, where 10 000 requests a
	// second answered in 120 ms are about 1200 waiting. A request above it is
	// not sent and is counted: the run is invalid when more than 1 % of the
	// scheduled requests were not sent or were sent late.
	maxInflight = 8_000
	// maxAnswer is the largest body that is read.
	maxAnswer = 64 << 10
	// maxExamples of invalid answers are kept.
	maxExamples = 20
	// closeLimit is how long the rows are written after the last answer.
	closeLimit = 15 * time.Second
	// countLimit is the wait for the store before a run.
	countLimit = 10 * time.Second
)

// defaultEpoch is the business time at the start of a run that names none: that
// of run number 0 (TZ 7.3). It is constant, so that one seed gives one truth.
var defaultEpoch = time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)

// Config of the exchange.
type Config struct {
	Files  *settings.Files
	Store  truth.Store
	Log    *slog.Logger
	Now    func() time.Time
	Target string // the address of the bidder, unless a run names another
	// Metrics is made once for the process.
	Metrics *Metrics

	// Transport makes the transport of a run; nil means one of net/http without
	// a limit of connections.
	Transport func() http.RoundTripper
	PoolSize  int           // 0: the size of the laboratory
	Inflight  int           // 0: maxInflight
	Limits    *truth.Limits // nil: truth.DefaultLimits
	// OnRun is told the run_id when a run begins and "" when it is over; it
	// must not block. nil: nobody is told.
	OnRun func(runID string)
}

// Request starts a run.
type Request struct {
	Run      uint64   `json:"run"`
	RunID    string   `json:"run_id"` // "" means the number
	Scenario string   `json:"scenario"`
	Set      []string `json:"set"`  // "key=value", as --set of lab run
	Seed     uint64   `json:"seed"` // 0 means traffic.seed
	// StartMs is the moment of the first request, 0 means as soon as ready.
	StartMs int64 `json:"start_ms"`
	// EpochMs is the business time at the start, 0 means defaultEpoch, which a
	// time scale above 1 does not allow; TimeScale 0 takes that of the scenario.
	EpochMs   int64  `json:"epoch_ms"`
	TimeScale int    `json:"time_scale"`
	Target    string `json:"target"`
}

// plan is a checked request.
type plan struct {
	Request
	settings *settings.Run
	target   *url.URL
}

func (c *Config) check(r Request) (plan, error) {
	p := plan{Request: r}
	if r.Run == 0 || r.Scenario == "" {
		return p, errors.New("want a number of the run above zero and a scenario")
	}
	if p.RunID == "" {
		p.RunID = strconv.FormatUint(r.Run, 10)
	}
	sets := slices.Clone(r.Set)
	if r.Seed != 0 {
		sets = append(sets, "market.seed="+strconv.FormatUint(r.Seed, 10))
	}
	run, err := c.Files.Resolve(r.Scenario, sets)
	if err != nil {
		return p, err
	}
	if run.Keys.Seed == nil {
		return p, errors.New("the number of campaigns comes from a profile: set DSP_PROFILE")
	}
	if p.TimeScale == 0 {
		p.TimeScale = run.Scenario.TimeScale
	}
	if p.TimeScale < 0 || p.StartMs < 0 || p.EpochMs < 0 {
		return p, errors.New("time_scale, start_ms and epoch_ms may not be below zero")
	}
	if p.EpochMs == 0 {
		if p.TimeScale > 1 {
			return p, errors.New("epoch_ms is needed with a time scale above 1")
		}
		p.EpochMs, p.TimeScale = defaultEpoch.UnixMilli(), 1
	}
	if err := settings.CheckLength(r.Scenario, run.Scenario, p.TimeScale); err != nil {
		return p, err
	}
	if _, err := schedule.New(run.Scenario, run.Traffic.DayCurve, time.Time{}, p.TimeScale); err != nil {
		return p, err
	}
	target := p.Target
	if target == "" {
		target = c.Target
	}
	u, err := url.Parse(target)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return p, errors.New("target: want an address like http://bidder:8080")
	}
	p.settings, p.target = run, u
	return p, nil
}

// run is one run. Everything it counts lives here: the next run starts clean.
type run struct {
	cfg  *Config
	plan plan

	market    *market.Model
	pool      *pool.Pool
	sched     *schedule.Plan
	transport http.RoundTripper
	writer    *truth.Writer
	urls      []*url.URL // of the exchanges of the pool, by Entry.Exchange
	metrics   []exchangeMetrics
	tmax      time.Duration
	campaigns int
	start     time.Time // set before the first request

	sends    sync.WaitGroup
	requests context.Context // of the requests: a stop does not cancel them

	mu       sync.Mutex
	state    string
	err      error
	inflight int
	total    tally
	warmup   tally
	segments []*segment // the warm-up first, if there is one
	seconds  []*second
	examples []Example
	ramp     Ramp
	// bids is nil in a run that pauses no campaigns.
	bids *bidLog
	// stoppedAt is the step that ended the ramp, nil if none did.
	stoppedAt *segment
	// transportErrors are the requests without an answer, by the kind of error.
	transportErrors []TransportError
	errorLogged     time.Time
	errorsSilent    uint64 // not logged since errorLogged
	stopped         bool
	end             time.Time
	report          truth.Report
}

type segment struct {
	schedule.Segment
	tally
	verdict string
}

type second struct {
	tally
	warmup  bool
	segment int
}

// job is one request of the schedule.
type job struct {
	seq    uint64
	at     time.Duration // from the start
	second int
	warmup bool
	seg    int // index in run.segments
}

// execute does the whole run. ctx ends the sending.
func (r *run) execute(ctx context.Context) {
	err := r.prepare(ctx)
	if err == nil {
		err = r.send(ctx)
	}
	r.finish(ctx, err)
}

func (r *run) prepare(ctx context.Context) error {
	s := r.plan.settings
	sizes := s.Keys.Seed
	var err error
	if r.market, err = market.New(s.Traffic, sizes.Campaigns); err != nil {
		return err
	}
	r.campaigns = sizes.Campaigns
	r.tmax = time.Duration(s.Keys.TmaxDefaultMs) * time.Millisecond
	// The same cut of the advertisers as lab seed makes.
	r.pool, err = pool.Build(r.market, s.Exchanges, pool.Options{
		Size: r.cfg.PoolSize, Advertisers: min(sizes.Advertisers, sizes.Campaigns),
		TmaxMs: s.Keys.TmaxDefaultMs, Run: r.plan.Run,
	})
	if err != nil {
		return err
	}
	// JoinPath of an address without a path would give a path without its
	// leading slash.
	base := *r.plan.target
	if base.Path == "" {
		base.Path = "/"
	}
	for _, e := range s.Exchanges {
		if e.Enabled {
			r.urls = append(r.urls, base.JoinPath("openrtb", e.Name))
			r.metrics = append(r.metrics, r.cfg.Metrics.forExchange(e.Name))
		}
	}
	countCtx, cancel := context.WithTimeout(ctx, countLimit)
	defer cancel()
	n, err := r.cfg.Store.Count(countCtx, r.plan.RunID)
	if err != nil {
		// A stop, whatever the store makes of a cancelled call.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("truth.auctions is not available: %w", err)
	}
	if n > 0 {
		return fmt.Errorf("run_id %s already has %d rows in truth.auctions", r.plan.RunID, n)
	}
	return ctx.Err()
}

// send is the generator of the open model: it wakes at the moment of the next
// request and never waits for an answer.
func (r *run) send(ctx context.Context) error {
	now := r.cfg.Now()
	start := now
	if r.plan.StartMs != 0 {
		start = time.UnixMilli(r.plan.StartMs)
		if start.Before(now) {
			return fmt.Errorf("the run was ready %v after its start time", now.Sub(start).Round(time.Millisecond))
		}
		// On the monotonic clock, like all other moments of the run.
		start = now.Add(start.Sub(now))
	}
	epoch := time.UnixMilli(r.plan.EpochMs)
	s := r.plan.settings
	sched, err := schedule.New(s.Scenario, s.Traffic.DayCurve, epoch, r.plan.TimeScale)
	if err != nil {
		return err
	}
	r.sched = sched

	newTransport := r.cfg.Transport
	if newTransport == nil {
		newTransport = defaultTransport
	}
	r.transport = newTransport()
	limits := truth.DefaultLimits
	if r.cfg.Limits != nil {
		limits = *r.cfg.Limits
	}
	r.writer = truth.NewWriter(r.cfg.Store, r.plan.RunID, limits, r.cfg.Log)
	r.requests = context.WithoutCancel(ctx)

	r.mu.Lock()
	r.start = start
	r.state = StateRunning
	r.mu.Unlock()
	r.cfg.Metrics.running.Set(1)
	r.log(slog.LevelInfo, "run started", "run_id", r.plan.RunID, "scenario", r.plan.Scenario,
		"seed", s.Traffic.Seed, "campaigns", r.campaigns, "start_ms", start.UnixMilli())
	r.dispatch(ctx)
	return nil
}

func (r *run) dispatch(ctx context.Context) {
	arrivals := r.sched.Arrivals(r.plan.settings.Traffic.Seed)
	stopWhen := r.plan.settings.Scenario.Load.StopWhen
	// A step is judged when a request still unanswered is late and over p99.
	var margin time.Duration
	if stopWhen != nil {
		margin = max(r.tmax, time.Duration(stopWhen.P99Ms*float64(time.Millisecond))) + time.Millisecond
	}
	limit := r.cfg.Inflight
	if limit == 0 {
		limit = maxInflight
	}
	timer := time.NewTimer(0)
	defer timer.Stop()

	current := -1 // index in r.segments
	var waiting []int
	seq := uint64(0)
	at, ok := arrivals.Next()
	for ok {
		if s := r.sched.SegmentAt(at); current < 0 || s.Index != r.segments[current].Index {
			if stopWhen != nil && current >= 0 && !r.segments[current].Warmup {
				waiting = append(waiting, current)
			}
			current = r.addSegment(s)
			r.cfg.Metrics.offered.Set(float64(s.RPS))
		}
		wake := r.start.Add(at)
		var judgeAt time.Time
		if len(waiting) > 0 {
			judgeAt = r.start.Add(r.segments[waiting[0]].End + margin)
			if judgeAt.Before(wake) {
				wake = judgeAt
			}
		}
		now := r.cfg.Now()
		if wait := wake.Sub(now); wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				return
			}
			now = r.cfg.Now()
		} else if ctx.Err() != nil {
			return
		}
		if len(waiting) > 0 && !now.Before(judgeAt) {
			if r.judge(waiting[0], stopWhen) != VerdictOK {
				return
			}
			waiting = waiting[1:]
			continue
		}
		if now.Before(r.start.Add(at)) {
			continue
		}
		warmup := r.segments[current].Warmup
		j := job{seq: seq, at: at, second: int(at / time.Second), warmup: warmup, seg: current}
		if r.schedule(j, limit) {
			r.sends.Add(1)
			go r.one(j)
		}
		seq++
		at, ok = arrivals.Next()
	}
}

func (r *run) addSegment(s schedule.Segment) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.segments = append(r.segments, &segment{Segment: s})
	return len(r.segments) - 1
}

// count applies f to every tally a request belongs to. r.mu is held.
func (r *run) count(j job, f func(t *tally)) {
	f(&r.seconds[j.second].tally)
	f(&r.segments[j.seg].tally)
	if j.warmup {
		f(&r.warmup)
	} else {
		f(&r.total)
	}
}

// schedule counts a request and says whether it may be sent.
func (r *run) schedule(j job, limit int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(r.seconds) <= j.second {
		r.seconds = append(r.seconds, &second{warmup: j.warmup, segment: r.segments[j.seg].Index})
	}
	send := r.inflight < limit
	r.count(j, func(t *tally) {
		t.Scheduled++
		if send {
			t.Sent++
		} else {
			t.Unsent++
		}
	})
	if send {
		r.inflight++
		r.cfg.Metrics.inflight.Inc()
	} else {
		r.cfg.Metrics.unsent.Inc()
	}
	return send
}

// judge gives the verdict of the step i, whose requests are all scheduled.
func (r *run) judge(i int, limits *settings.StopWhen) string {
	r.mu.Lock()
	s := r.segments[i]
	// A step that could send nothing, because the bound was full, is told by
	// the last part before it that sent.
	told := s
	for k := i - 1; told.Sent == 0 && k >= 0; k-- {
		told = r.segments[k]
	}
	s.verdict = verdictOf(&s.tally, &told.tally, limits)
	if s.verdict == VerdictOK {
		r.ramp.LastOKRPS = s.RPS
	} else {
		r.ramp.StoppedBy, r.ramp.StoppedRPS = s.verdict, s.RPS
		r.stoppedAt = s
	}
	verdict := s.verdict
	line := []any{"run_id", r.plan.RunID, "rps", s.RPS, "verdict", verdict,
		"sent", s.Sent, "late", s.Late, "lagged", s.Lagged, "unsent", s.Unsent}
	r.mu.Unlock()
	r.log(slog.LevelInfo, "step judged", line...)
	return verdict
}

// log writes from a goroutine of its own, so that an output that hangs does not
// stop the sending. The end of the run waits for it.
func (r *run) log(level slog.Level, message string, args ...any) {
	r.sends.Add(1)
	go func() {
		defer r.sends.Done()
		r.cfg.Log.Log(r.requests, level, message, args...)
	}()
}

// verdictOf judges a step by the requests of told, which is the step itself
// unless it sent none. A request without an answer counts as late and as slower
// than any limit.
//
// A generator that is behind is never taken for a limit of the bidder: it may
// read answers late and fill the bound of requests by itself. Requests are
// unsent while too many are without an answer, whoever is the cause.
func verdictOf(step, told *tally, limits *settings.StopWhen) string {
	within := func(late, sent uint64, p99 int64) bool {
		return float64(late) <= limits.TimeoutShare*float64(sent) && p99 >= 0 && float64(p99) <= limits.P99Ms*1000
	}
	done := told.done()
	// A send that has not begun by now is behind its schedule too.
	if above(told.Lagged+told.Sent-told.started, told.Sent) {
		onTime := told.started - told.Lagged
		missing := onTime - (done - told.lagDone)
		if step.Unsent == 0 && within(told.Late-told.lagLate+missing, onTime, told.onTime.percentile(990, missing)) {
			return VerdictGenerator
		}
		return VerdictUnclear
	}
	// Of the sends that have begun: one that has not is no fault of the bidder.
	missing := told.started - done
	switch {
	case !within(told.Late+missing, told.started, told.latency.percentile(990, missing)):
		return VerdictBidder
	case above(step.Unsent, step.Scheduled):
		return VerdictUnclear
	}
	return VerdictOK
}

var buffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// one sends a request, waits for the answer and holds the auction.
func (r *run) one(j job) {
	defer r.sends.Done()
	due := r.start.Add(j.at)
	i := r.pool.Index(j.seq)
	entry, exchange := r.pool.Entry(i), r.pool.Exchange(i)
	body := r.pool.Append(nil, i, j.seq, due.UnixMilli())

	sentAt := r.cfg.Now()
	lag := sentAt.Sub(due)
	// Known now: the verdict of a step must not wait for the answer.
	lagged := lag > lagLimit
	r.mu.Lock()
	r.count(j, func(t *tally) {
		t.started++
		t.maxLag = max(t.maxLag, lag)
		if lagged {
			t.Lagged++
		}
	})
	r.mu.Unlock()
	buf := buffers.Get().(*bytes.Buffer)
	buf.Reset()
	defer buffers.Put(buf)
	status, err := r.exchangeOnce(r.urls[entry.Exchange], body, buf)
	latency := r.cfg.Now().Sub(due)
	if err != nil {
		// No answer is not a fast answer.
		latency = max(latency, waitLimit)
	}
	secrets := func() []string {
		s := []string{"exch-user-" + strconv.Itoa(int(entry.User))}
		if entry.Known {
			s = append(s, r.market.UserID(entry.User))
		}
		return s
	}
	if err != nil {
		r.noAnswer(err, secrets)
	}
	late := latency > r.tmax

	want := answer.Expect{
		RequestID: r.pool.RequestID(j.seq), ImpID: pool.ImpID, Currency: exchange.Currency,
		FloorMicros: entry.FloorMicros, BlockedAdv: r.pool.Badv(i), SendsBURL: exchange.SendsBURL,
		Campaigns: r.campaigns,
	}
	if entry.Banner {
		size := r.market.Size(entry.Size)
		want.Width, want.Height = size.Width, size.Height
	}
	var bid *answer.Bid
	reason := answer.OK
	switch {
	case err != nil:
	case buf.Len() > maxAnswer:
		reason = answer.BadBody
	default:
		bid, reason = answer.Check(status, buf.Bytes(), &want)
	}

	competitor, competitorErr := r.market.CompetitorBid(entry.Domain, j.seq)
	if competitorErr != nil {
		r.fail(fmt.Errorf("competitor bid: %w", competitorErr))
	}
	mu, sigma := r.market.Competitor(entry.Domain)
	row := truth.Row{
		SentAt: sentAt, RequestID: want.RequestID, LatencyUs: uint32(min(latency.Microseconds(), math.MaxUint32)),
		BidID: truth.NoBidID, CompetitorMu: float32(mu), CompetitorSigma: float32(sigma),
	}
	got := auction.Answer{Invalid: reason != answer.OK, Late: late, Bid: bid != nil}
	if bid != nil {
		got.PriceMicros = bid.PriceMicros
		row.BidID, row.CampaignID = bid.ID, bid.CampaignID
		// An invalid answer may name a campaign that the run does not have.
		if bid.CampaignID >= 1 && int64(bid.CampaignID) <= int64(r.campaigns) {
			hour := r.sched.Business(j.at).UTC().Hour()
			row.TrueCTR = float32(r.market.CTR(entry.Attrs, bid.CampaignID, hour, j.seq))
			row.TrueCVR = float32(r.market.CVR())
		}
	}
	row.Outcome, row.Money = auction.Settle(entry.AuctionType, got, competitor, entry.FloorMicros)

	var example *Example
	if reason != answer.OK {
		r.cfg.Metrics.invalid.WithLabelValues(string(reason)).Inc()
		if r.wantsExample() {
			example = &Example{
				Reason: reason, RequestID: want.RequestID, Exchange: exchange.Name, Status: status, Warmup: j.warmup,
				Body: answer.Redact(buf.Bytes(), secrets()...),
			}
		}
	}
	if !j.warmup {
		r.writer.Add(row)
		r.cfg.Metrics.rows.WithLabelValues("added").Inc()
	}
	m := &r.metrics[entry.Exchange]
	m.count(row.Outcome)
	m.latency.Observe(latency.Seconds())
	r.cfg.Metrics.lag.Observe(max(lag, 0).Seconds())
	r.cfg.Metrics.inflight.Dec()

	r.mu.Lock()
	defer r.mu.Unlock()
	r.inflight--
	if r.bids != nil {
		var campaign uint32
		bidID := ""
		if bid != nil {
			campaign, bidID = bid.CampaignID, bid.ID
		}
		r.bids.note(sentAt.UnixMicro(), campaign, bidID, reason != answer.OK, err != nil)
	}
	if !lagged {
		r.segments[j.seg].onTime.add(latency.Microseconds())
	}
	if example != nil && len(r.examples) < maxExamples {
		r.examples = append(r.examples, *example)
	}
	r.count(j, func(t *tally) {
		t.latency.add(latency.Microseconds())
		if lagged {
			t.lagDone++
			if late {
				t.lagLate++
			}
		}
		if late {
			t.Late++
		}
		if err != nil {
			t.Errors++
		}
		switch row.Outcome {
		case truth.Won:
			t.Won++
		case truth.Lost:
			t.Lost++
		case truth.Nobid:
			t.Nobid++
		case truth.Invalid:
			t.Invalid++
		default:
			t.Timeout++
		}
	})
}

// wantsExample saves the work of making one that would be dropped.
func (r *run) wantsExample() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.examples) < maxExamples
}

// errorKind sorts the errors of the transport.
func errorKind(err error) string {
	var op *net.OpError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "wait"
	case errors.As(err, &op):
		return op.Op // dial, read or write
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "closed"
	}
	return "other"
}

// noAnswer keeps the first text of each kind of error and writes the log at most
// once a second. The text may quote what the bidder sent, so it is redacted;
// that is done only when the text is kept, as a hung bidder gives thousands of
// errors a second. Nothing is written under r.mu.
func (r *run) noAnswer(err error, secrets func() []string) {
	kind := errorKind(err)
	now := r.cfg.Now()
	r.mu.Lock()
	i := slices.IndexFunc(r.transportErrors, func(e TransportError) bool { return e.Kind == kind })
	first, logged := i < 0, now.Sub(r.errorLogged) >= time.Second
	if first {
		i = len(r.transportErrors)
		r.transportErrors = append(r.transportErrors, TransportError{Kind: kind})
	}
	r.transportErrors[i].Count++
	silent := r.errorsSilent
	if logged {
		r.errorLogged, r.errorsSilent = now, 0
	} else {
		r.errorsSilent++
	}
	r.mu.Unlock()
	if !first && !logged {
		return
	}
	text := answer.Redact([]byte(err.Error()), secrets()...)
	if first {
		r.mu.Lock()
		r.transportErrors[i].First = text
		r.mu.Unlock()
	}
	if logged {
		r.log(slog.LevelWarn, "requests without an answer", "run_id", r.plan.RunID, "kind", kind, "error", text,
			"not_logged_before", silent)
	}
}

// exchangeOnce posts body and reads the answer into buf, at most maxAnswer+1
// bytes of it.
func (r *run) exchangeOnce(u *url.URL, body []byte, buf *bytes.Buffer) (status int, err error) {
	ctx, cancel := context.WithTimeout(r.requests, waitLimit)
	defer cancel()
	req := &http.Request{
		Method: http.MethodPost, URL: u, Host: u.Host, Header: requestHeader,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		ContentLength: int64(len(body)), Body: io.NopCloser(bytes.NewReader(body)),
		// Lets the transport send again on a kept connection that the server has
		// closed, if nothing was written.
		GetBody: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil },
	}
	resp, err := r.transport.RoundTrip(req.WithContext(ctx))
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := buf.ReadFrom(io.LimitReader(resp.Body, maxAnswer+1)); err != nil {
		return resp.StatusCode, err
	}
	return resp.StatusCode, nil
}

// requestHeader is shared by all requests; transports do not change it.
var requestHeader = http.Header{"Content-Type": {"application/json"}, "X-Openrtb-Version": {"2.6"}}

func defaultTransport() http.RoundTripper {
	return &http.Transport{
		// No limit of connections: it would close the loop of the load.
		MaxIdleConnsPerHost: 1 << 20,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		// A request is about 1 KB and an answer 2 KB: half the default buffers.
		ReadBufferSize:  2 << 10,
		WriteBufferSize: 2 << 10,
	}
}

// fail records the first error that makes the run useless.
func (r *run) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err == nil {
		r.err = err
	}
}

// finish waits for the answers and the rows.
func (r *run) finish(ctx context.Context, err error) {
	stopped := ctx.Err() != nil
	// A stop while preparing is not a failure.
	if err != nil && (!stopped || !errors.Is(err, context.Canceled)) {
		r.fail(err)
	}
	r.mu.Lock()
	r.stopped = stopped
	r.state = StateStopping
	r.mu.Unlock()
	r.sends.Wait()
	var report truth.Report
	if r.writer != nil {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeLimit)
		report = r.writer.Close(closeCtx)
		cancel()
		r.cfg.Metrics.rows.WithLabelValues("written").Add(float64(report.Written))
	}
	if t, ok := r.transport.(interface{ CloseIdleConnections() }); ok {
		t.CloseIdleConnections()
	}
	r.cfg.Metrics.running.Set(0)
	r.cfg.Metrics.offered.Set(0)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.report = report
	r.end = r.cfg.Now()
	r.state = StateDone
	if r.err != nil {
		r.state = StateFailed
	}
	// The pool is the large part of a run and is not needed any more.
	r.pool, r.market, r.transport = nil, nil, nil
	r.cfg.Log.Info("run ended", "run_id", r.plan.RunID, "state", r.state, "stopped", stopped,
		"requests", r.total.Sent, "rows_in_table", report.InTable)
}

func (r *run) status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.statusLocked()
}

func (r *run) statusLocked() Status {
	s := Status{
		State: r.state, Run: r.plan.Run, RunID: r.plan.RunID, Scenario: r.plan.Scenario,
		Counts: sum(r.total.Counts, r.warmup.Counts),
	}
	if r.state == StateRunning {
		s.RecentP99Us = r.recentP99()
	}
	if !r.start.IsZero() {
		s.StartMs = r.start.UnixMilli()
	}
	if r.err != nil {
		s.Error = r.err.Error()
	}
	return s
}

// recentSeconds is the window of Status.RecentP99Us.
const recentSeconds = 10

// recentP99 is the p99 of the requests scheduled in the last recentSeconds
// whole seconds before the previous one, warm-up excluded: an answer still
// awaited after a second is above any limit. 0 if there are none, -1 if the p99
// is one of the requests without an answer. r.mu is held.
func (r *run) recentP99() int64 {
	to := int(r.cfg.Now().Sub(r.start)/time.Second) - 1
	var all hist
	var missing uint64
	for i := max(to-recentSeconds, 0); i < min(to, len(r.seconds)); i++ {
		if s := r.seconds[i]; !s.warmup {
			all.merge(&s.latency)
			missing += s.Sent - s.done()
		}
	}
	return all.percentile(990, missing)
}

func sum(a, b Counts) Counts {
	return Counts{
		Scheduled: a.Scheduled + b.Scheduled, Sent: a.Sent + b.Sent, Unsent: a.Unsent + b.Unsent,
		Lagged: a.Lagged + b.Lagged, Won: a.Won + b.Won, Lost: a.Lost + b.Lost, Nobid: a.Nobid + b.Nobid,
		Invalid: a.Invalid + b.Invalid, Timeout: a.Timeout + b.Timeout, Late: a.Late + b.Late, Errors: a.Errors + b.Errors,
	}
}

// result is nil until the run has ended.
func (r *run) result() *Result {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != StateDone && r.state != StateFailed {
		return nil
	}
	s := r.plan.settings
	res := &Result{
		Status: r.statusLocked(), Seed: s.Traffic.Seed, Campaigns: s.Keys.Seed.Campaigns,
		TmaxMs: s.Keys.TmaxDefaultMs, TimeScale: r.plan.TimeScale, EpochMs: r.plan.EpochMs,
		EndMs: r.end.UnixMilli(), Stopped: r.stopped,
		Total: r.total.summary(), Warmup: r.warmup.summary(),
		Truth: r.report, Examples: slices.Clone(r.examples), TransportErrors: slices.Clone(r.transportErrors), SkippedFaults: skippedFaults(s.Scenario.Faults),
	}
	for _, seg := range r.segments {
		end := seg.End
		if end == 0 {
			end = r.sched.End()
		}
		res.Segs = append(res.Segs, Segment{
			Index: seg.Index, Name: seg.Name, RPS: seg.RPS, StartS: seg.Start.Seconds(), EndS: end.Seconds(),
			Verdict: seg.verdict, Summary: seg.summary(),
		})
	}
	for i, sec := range r.seconds {
		res.Seconds = append(res.Seconds, Second{Second: i, Warmup: sec.warmup, Segment: sec.segment, Summary: sec.summary()})
	}
	if s.Scenario.Load.Shape == "step" {
		ramp := r.ramp
		ramp.LastOKValid = r.passedStepsCount()
		res.Ramp = &ramp
	}
	res.InvalidReasons = r.problems()
	res.Valid = len(res.InvalidReasons) == 0
	return res
}

// passedStepsCount tells whether the steps that passed can be reported. r.mu is
// held.
func (r *run) passedStepsCount() bool {
	if r.ramp.LastOKRPS == 0 || r.err != nil || (r.writer != nil && r.report.Problem() != "") {
		return false
	}
	for _, s := range r.segments {
		if s.verdict == VerdictOK && above(s.Lagged+s.Unsent, s.Scheduled) {
			return false
		}
	}
	return true
}

// problems say why the measurement does not count (TZ 7.1). r.mu is held.
func (r *run) problems() []string {
	var out []string
	if r.err != nil {
		out = append(out, "the run failed: "+r.err.Error())
	}
	if r.total.Sent == 0 {
		out = append(out, "no request of the measurement was sent")
	}
	if r.total.Sent > 0 && r.total.Errors == r.total.Sent {
		out = append(out, "no request of the measurement got an answer")
	}
	// The step that the bidder has broken may leave requests unsent. What left
	// after it, before its verdict, measures nothing.
	excused, after := uint64(0), Counts{}
	stopped := false
	for _, s := range r.segments {
		if s.Warmup {
			continue
		}
		if stopped {
			after = sum(after, s.Counts)
			continue
		}
		stopped = s == r.stoppedAt
		bad := s.Lagged + s.Unsent
		if s.verdict == VerdictBidder {
			bad, excused = s.Lagged, excused+s.Unsent
		}
		if above(bad, s.Scheduled) {
			out = append(out, fmt.Sprintf("%s in %s of %d rps: %d of %d requests",
				ReasonBehind, s.Name, s.RPS, bad, s.Scheduled))
		}
	}
	scheduled := r.total.Scheduled - after.Scheduled
	if bad := r.total.Lagged + r.total.Unsent - after.Lagged - after.Unsent - excused; above(bad, scheduled-excused) {
		out = append(out, fmt.Sprintf("%s: %d of %d requests", ReasonBehind, bad, scheduled))
	}
	if r.writer != nil {
		if p := r.report.Problem(); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// skippedFaults are the keys of faults that stage 1 does not do.
func skippedFaults(f settings.Faults) []string {
	var out []string
	for _, k := range []struct {
		key string
		set bool
	}{
		{"faults.dup_share", f.DupShare > 0},
		{"faults.late_share", f.LateShare > 0},
		{"faults.lost_share", f.LostShare > 0},
		{"faults.forged_share", f.ForgedShare > 0},
		{"faults.overprice_share", f.OverpriceShare > 0},
		{"faults.actions", len(f.Actions) > 0},
	} {
		if k.set {
			out = append(out, k.key)
		}
	}
	return out
}
