// Package api is the public HTTP API of control (TZ 6.2), described in
// api/rest/openapi.yaml. It logs no keys, no hashes and no bodies.
package api

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"dsp-lab/platform/blob"
	"dsp-lab/platform/config"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/keys"
)

const (
	// dbTimeout bounds the queries of one request: a database that hangs gives
	// 503, not a request without an end.
	dbTimeout = 10 * time.Second
	// IOTimeout is how long a client may take to send a request or to take an
	// answer. It is the ReadTimeout of the server too, so that it holds for the
	// requests that are refused before their body is read.
	IOTimeout = 10 * time.Second
)

// Options are what the API works with.
type Options struct {
	Pool *pgxpool.Pool
	// Files takes the lists of users; nil: the storage is not set, the uploads
	// answer 503.
	Files          blob.Store
	Exchanges      []config.Exchange
	MaxBodyBytes   int64
	MaxUploadBytes int64
	PageSize       int
	// Now is the technical clock: the deadlines of connections.
	Now func() time.Time
	// Ready reports that the key of the administrator is in the database. Until
	// then every request answers 503: an earlier key may still be in force.
	Ready   func() bool
	Errors  *obs.Throttle
	Metrics prometheus.Registerer
}

type api struct {
	Options
	exchangeIDs []uint32
	currencies  []string // that every enabled exchange trades in
	requests    *prometheus.CounterVec
	seconds     *prometheus.HistogramVec
}

// route is one operation. The openapi test compares this table with the
// description.
type route struct {
	method, path string
	admin        bool // only the administrator, others get 403
	ifMatch      bool // needs the version of the campaign
	// The bodies of the description: values of the types, nil for none.
	request, response any
	status            int
	handle            func(*api, *call) error
}

var routes = []route{
	{method: "POST", path: "/v1/advertisers", admin: true, request: advertiserRequest{}, response: Advertiser{},
		status: 201, handle: (*api).createAdvertiser},
	{method: "GET", path: "/v1/advertisers/{id}", response: Advertiser{}, status: 200, handle: (*api).getAdvertiser},
	{method: "POST", path: "/v1/advertisers/{id}/topups", status: 501, handle: (*api).topUp},
	{method: "POST", path: "/v1/campaigns", request: campaignRequest{}, response: campaignBody,
		status: 201, handle: (*api).createCampaign},
	{method: "GET", path: "/v1/campaigns", response: CampaignList{}, status: 200, handle: (*api).listCampaigns},
	{method: "GET", path: "/v1/campaigns/{id}", response: campaignBody, status: 200, handle: (*api).getCampaign},
	{method: "PATCH", path: "/v1/campaigns/{id}", ifMatch: true, request: campaignPatch{}, response: campaignBody,
		status: 200, handle: (*api).patchCampaign},
	{method: "POST", path: "/v1/campaigns/{id}/pause", ifMatch: true, response: campaignBody, status: 200,
		handle: (*api).pause},
	{method: "POST", path: "/v1/campaigns/{id}/resume", ifMatch: true, response: campaignBody, status: 200,
		handle: (*api).resume},
	{method: "POST", path: "/v1/campaigns/{id}/creatives", ifMatch: true, request: creativeBody,
		response: creativeAnswer, status: 201, handle: (*api).createCreative},
	{method: "GET", path: "/v1/campaigns/{id}/stats", status: 501, handle: (*api).stats},
	{method: "POST", path: "/v1/creatives/{id}/moderate", admin: true, ifMatch: true, request: moderationRequest{},
		response: creativeAnswer, status: 200, handle: (*api).moderate},
	{method: "POST", path: "/v1/segments", request: segmentRequest{}, response: Segment{}, status: 201,
		handle: (*api).createSegment},
	{method: "POST", path: "/v1/segments/{id}/upload", response: Upload{}, status: 201, handle: (*api).uploadOne},
	{method: "POST", path: "/v1/segments/upload", admin: true, response: Upload{}, status: 201,
		handle: (*api).uploadMany},
	{method: "POST", path: "/v1/system/kill-switch", admin: true, request: killSwitchRequest{},
		response: KillSwitch{}, status: 200, handle: (*api).killSwitch},
}

// New returns the handler of the API.
func New(o Options) http.Handler {
	a := &api{
		Options: o,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "control_http_requests_total", Help: "Requests of the API by route and status.",
		}, []string{"route", "code"}),
		seconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "control_http_request_seconds", Help: "Time of the requests of the API.",
			Buckets: obs.LatencyBuckets,
		}, []string{"route", "code"}),
	}
	o.Metrics.MustRegister(a.requests, a.seconds)
	enabled := map[string]int{}
	total := 0
	for _, e := range o.Exchanges {
		a.exchangeIDs = append(a.exchangeIDs, uint32(e.ID))
		if e.Enabled {
			enabled[e.Currency]++
			total++
		}
	}
	for currency, n := range enabled {
		if n == total {
			a.currencies = append(a.currencies, currency)
		}
	}

	mux := http.NewServeMux()
	for _, r := range routes {
		pattern := r.method + " " + r.path
		mux.Handle(pattern, a.operation(pattern, r))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		// No route: the mux says 404 or 405, in our form.
		start := a.Now()
		var probe probeWriter
		mux.ServeHTTP(&probe, r)
		p := &Problem{Status: http.StatusNotFound, Detail: "no such path"}
		if probe.status == http.StatusMethodNotAllowed {
			p = &Problem{Status: probe.status, Detail: "the path has no such method"}
			w.Header().Set("Allow", probe.Header().Get("Allow"))
		}
		a.writeProblem(w, p)
		a.observe("other", p.Status, start)
	})
}

type probeWriter struct {
	header http.Header
	status int
}

func (w *probeWriter) Header() http.Header {
	if w.header == nil {
		w.header = http.Header{}
	}
	return w.header
}
func (w *probeWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *probeWriter) WriteHeader(status int)      { w.status = status }

func (a *api) observe(route string, status int, start time.Time) {
	code := strconv.Itoa(status)
	a.requests.WithLabelValues(route, code).Inc()
	a.seconds.WithLabelValues(route, code).Observe(a.Now().Sub(start).Seconds())
}

// call is one request after authentication.
type call struct {
	w         http.ResponseWriter
	r         *http.Request
	ctx       context.Context // for the database, with dbTimeout
	cancel    context.CancelFunc
	who       keys.Principal
	route     route
	status    int
	committed bool // an answer is written
}

func (a *api) operation(pattern string, rt route) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := a.Now()
		c := &call{w: w, r: r, route: rt, cancel: func() {}}
		c.newDeadline()
		defer func() {
			c.cancel()
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				// The value of a panic may carry data of the request.
				a.Errors.Error("panic in a request", "route", pattern)
				if !c.committed {
					a.answerProblem(c, &Problem{Status: http.StatusInternalServerError})
				}
			}
			a.observe(pattern, c.status, start)
		}()
		if err := a.serve(c); err != nil {
			a.fail(c, pattern, err)
		}
	})
}

// newDeadline gives the queries that follow dbTimeout from now: the time a
// client took to send its body is not theirs.
func (c *call) newDeadline() {
	c.cancel()
	c.ctx, c.cancel = context.WithTimeout(c.r.Context(), dbTimeout)
}

func (a *api) serve(c *call) error {
	if !a.Ready() {
		return &Problem{Status: http.StatusServiceUnavailable, Detail: "the service is starting"}
	}
	scheme, key, _ := strings.Cut(c.r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || key == "" {
		return unauthorized
	}
	who, err := keys.Find(c.ctx, a.Pool, key)
	if errors.Is(err, keys.ErrUnknown) {
		return unauthorized
	}
	if err != nil {
		return err
	}
	c.who = who
	if c.route.admin && who.Role != keys.Admin {
		return &Problem{Status: http.StatusForbidden, Detail: "only the administrator may do this"}
	}
	return c.route.handle(a, c)
}

func (a *api) fail(c *call, pattern string, err error) {
	var p *Problem
	if !errors.As(err, &p) {
		p = &Problem{Status: http.StatusInternalServerError}
		if db.Unavailable(err) {
			p = &Problem{Status: http.StatusServiceUnavailable, Detail: "try again later"}
		}
		a.Errors.Error("request failed", "route", pattern, "cause", db.Cause(err))
	}
	a.answerProblem(c, p)
}

// Problem is an error of the API, application/problem+json (RFC 9457).
type Problem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail,omitempty"`
}

func (p *Problem) Error() string { return strconv.Itoa(p.Status) + " " + p.Detail }

// The same answer for a missing, an unknown and a revoked key.
var unauthorized = &Problem{Status: http.StatusUnauthorized, Detail: "a valid access key is needed"}

var notFound = &Problem{Status: http.StatusNotFound, Detail: "no such object"}

func badRequest(detail string) error { return &Problem{Status: http.StatusBadRequest, Detail: detail} }

func unprocessable(detail string) error {
	return &Problem{Status: http.StatusUnprocessableEntity, Detail: detail}
}

func conflict(detail string) error { return &Problem{Status: http.StatusConflict, Detail: detail} }

func (a *api) writeProblem(w http.ResponseWriter, p *Problem) {
	filled := *p
	filled.Type, filled.Title = "about:blank", http.StatusText(p.Status)
	if p.Status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	a.write(w, p.Status, "application/problem+json", &filled)
}

func (a *api) answerProblem(c *call, p *Problem) {
	c.status, c.committed = p.Status, true
	a.writeProblem(c.w, p)
}

// answer writes a successful answer.
func (a *api) answer(c *call, body any) error {
	c.status, c.committed = c.route.status, true
	a.write(c.w, c.status, "application/json", body)
	return nil
}

func (a *api) write(w http.ResponseWriter, status int, contentType string, body any) {
	data, err := json.Marshal(body)
	if err != nil { // a type of this package cannot be encoded: a mistake of the code
		a.Errors.Error("cannot encode an answer")
		status, data = http.StatusInternalServerError, nil
	}
	_ = http.NewResponseController(w).SetWriteDeadline(a.Now().Add(IOTimeout)) // not for a test recorder
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(data) // the client has gone
}

func (c *call) setVersion(version int64) {
	c.w.Header().Set("ETag", `"`+strconv.FormatInt(version, 10)+`"`)
}

// checkVersion compares If-Match with the version of the campaign. It is called
// after the object is known to be the caller's.
func (c *call) checkVersion(version int64) error {
	values := c.r.Header.Values("If-Match")
	if len(values) == 0 {
		return &Problem{Status: http.StatusPreconditionRequired, Detail: "If-Match with the version is needed"}
	}
	text := strings.TrimSpace(values[0])
	if len(text) >= 2 && text[0] == '"' && text[len(text)-1] == '"' {
		text = text[1 : len(text)-1]
	}
	got, err := strconv.ParseInt(text, 10, 64)
	if len(values) != 1 || err != nil || got != version {
		return stale
	}
	return nil
}

var stale = &Problem{Status: http.StatusPreconditionFailed, Detail: "the version has changed: read the campaign again"}

// id is the number in the path. A text that cannot be a number names no object.
func (c *call) id() (int32, error) {
	id, err := parseID(c.r.PathValue("id"))
	if err != nil {
		return 0, notFound
	}
	return id, nil
}

func parseID(text string) (int32, error) {
	n, err := strconv.ParseInt(text, 10, 32)
	if err == nil && n <= 0 {
		err = strconv.ErrRange
	}
	return int32(n), err
}

// body reads the whole body, which is a JSON object.
func (a *api) body(c *call) ([]byte, error) {
	control := http.NewResponseController(c.w)
	_ = control.SetReadDeadline(a.Now().Add(IOTimeout)) // not for a test recorder
	data, err := io.ReadAll(http.MaxBytesReader(c.w, c.r.Body, a.MaxBodyBytes))
	// The deadline is not lifted after an error: the server then reads what is
	// left of the body, and must not wait for it. After the end of a body the
	// server lifts it itself.
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return nil, &Problem{Status: http.StatusRequestEntityTooLarge, Detail: "the body is too large"}
	case err != nil:
		return nil, badRequest("cannot read the body")
	case !strings.HasPrefix(strings.TrimLeft(string(data), " \t\r\n"), "{"):
		return nil, badRequest("want a JSON object")
	}
	c.newDeadline()
	return data, nil
}

// decode refuses unknown and repeated names, names in another case, and numbers
// that are not integers of int64 where money is expected.
func decode(data []byte, into any) error {
	err := json.Unmarshal(data, into, json.RejectUnknownMembers(true))
	if err == nil {
		return checkNulls(data)
	}
	var semantic *json.SemanticError
	var syntactic *jsontext.SyntacticError
	switch {
	case errors.As(err, &semantic) && errors.Is(err, json.ErrUnknownName):
		return badRequest("unknown field " + strconv.Quote(string(semantic.JSONPointer)))
	case errors.As(err, &semantic):
		return badRequest("wrong value of " + strconv.Quote(string(semantic.JSONPointer)))
	case errors.As(err, &syntactic) && errors.Is(err, jsontext.ErrDuplicateName):
		return badRequest("repeated field " + strconv.Quote(string(syntactic.JSONPointer)))
	}
	return badRequest("the body is not JSON")
}

// nullable are the fields that null clears. No other request has these names.
var nullable = []string{"/total_budget_micros", "/ends_at", "/freq_count", "/freq_hours"}

// checkNulls refuses null anywhere else: the decoder would turn it into the
// zero value, and that into a default or into "no restriction". data is JSON.
func checkNulls(data []byte) error {
	d := jsontext.NewDecoder(bytes.NewReader(data))
	for {
		token, err := d.ReadToken()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return badRequest("the body is not JSON")
		}
		if token.Kind() != 'n' {
			continue
		}
		if at := string(d.StackPointer()); !slices.Contains(nullable, at) {
			return unprocessable(strconv.Quote(at) + " cannot be null")
		}
	}
}

func (a *api) read(c *call, into any) error {
	data, err := a.body(c)
	if err != nil {
		return err
	}
	return decode(data, into)
}

// tx runs f in one transaction.
func (a *api) tx(c *call, f func(pgx.Tx) error) error {
	return pgx.BeginFunc(c.ctx, a.Pool, f)
}

// snapshot runs f on one state of the database.
func (a *api) snapshot(c *call, f func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(c.ctx, a.Pool,
		pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, f)
}

func (a *api) knownCurrency(currency string) bool { return slices.Contains(a.currencies, currency) }
