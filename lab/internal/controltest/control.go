// Package controltest is a fake control for the tests of lab: the import of
// campaigns, the part of the public API that lab calls and the metric of the
// publisher. It is written from api/ and docs/decisions 018 and 019, not from
// the service. It serves HTTP in memory, so it works under testing/synctest,
// and gRPC on a listener.
package controltest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// Key of the administrator of the fake, and the key of a client of it, which
// sees no campaign of others and may not import.
const (
	Key       = "test-key-of-the-administrator-0123456789"
	ClientKey = "test-key-of-a-client-of-the-stand-012345"
)

// Campaign as the fake keeps it.
type Campaign struct {
	Status   string
	Version  uint64
	Message  *dspv1.Campaign // as last imported
	MaxBid   int64
	PausedAt time.Time // zero: never paused
	Edits    int
}

// Control is the fake. Set the faults before it is used.
type Control struct {
	// PageSize of the list.
	PageSize int
	// Published is what the metric says of the last record of the outbox; ok
	// false: there is no metric. nil: all is published at once.
	Published func(last uint64) (value uint64, ok bool)
	// Fail answers a request of the API with a status; 0 lets it through.
	Fail func(method, path string) int
	// Delay is how long a request of the API takes.
	Delay func(method, path string) time.Duration
	// BreakImportAfter ends the gRPC stream with an error after so many
	// campaigns; 0 never. The batches before stay.
	BreakImportAfter int
	// Told is called for each request of the API before it is served.
	Told func(method, path string)

	now       func() time.Time
	mu        sync.Mutex
	campaigns map[uint32]*Campaign
	outbox    uint64
	imports   int
}

// New makes an empty control whose pauses are told by the clock now.
func New(now func() time.Time) *Control {
	return &Control{PageSize: 100, now: now, campaigns: map[uint32]*Campaign{}}
}

// Import writes the campaigns as ImportCampaigns does: an unchanged one is
// skipped, active turns a campaign on again, without it it is paused.
func (c *Control) Import(_ context.Context, list []*dspv1.Campaign) (*dspv1.ImportSummary, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.imports++
	written := uint32(0)
	for _, m := range list {
		if c.write(m) {
			written++
		}
	}
	return &dspv1.ImportSummary{Imported: written, LastUpdateId: c.outbox}, nil
}

func (c *Control) write(m *dspv1.Campaign) bool {
	want := "paused"
	if m.GetActive() {
		want = "active"
	}
	old := c.campaigns[m.GetId()]
	stored := proto.CloneOf(m)
	stored.Version = 0
	if old != nil && old.Status == want && old.MaxBid == m.GetMaxBidMicros() {
		was := proto.CloneOf(old.Message)
		was.Active, was.MaxBidMicros = stored.Active, stored.MaxBidMicros
		if proto.Equal(was, stored) {
			return false
		}
	}
	next := &Campaign{Status: want, Version: 1, Message: stored, MaxBid: m.GetMaxBidMicros()}
	if old != nil {
		next.Version, next.PausedAt, next.Edits = old.Version+1, old.PausedAt, old.Edits
		if want == "active" {
			next.PausedAt = time.Time{}
		}
	}
	c.campaigns[m.GetId()] = next
	c.outbox++
	return true
}

// Get is a copy of a campaign, false if there is none.
func (c *Control) Get(id uint32) (Campaign, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	got := c.campaigns[id]
	if got == nil {
		return Campaign{}, false
	}
	return *got, true
}

// Count of the campaigns and of the imports.
func (c *Control) Count() (campaigns, imports int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.campaigns), c.imports
}

// Change raises the version of a campaign behind the back of the client.
func (c *Control) Change(id uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.campaigns[id].Version++
}

// ServeHTTP is the public API and /metrics, whatever the host.
func (c *Control) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.URL.Path == "/metrics" {
		c.metrics(w)
		return
	}
	if c.Told != nil {
		c.Told(req.Method, req.URL.Path)
	}
	if c.Delay != nil {
		if d := c.Delay(req.Method, req.URL.Path); d > 0 {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-req.Context().Done():
				return
			}
		}
	}
	switch req.Header.Get("Authorization") {
	case "Bearer " + Key:
	case "Bearer " + ClientKey:
		problem(w, http.StatusNotFound, "no such campaign")
		return
	default:
		problem(w, http.StatusUnauthorized, "no valid key")
		return
	}
	if c.Fail != nil {
		if code := c.Fail(req.Method, req.URL.Path); code != 0 {
			problem(w, code, "fault of the test")
			return
		}
	}
	rest, ok := strings.CutPrefix(req.URL.Path, "/v1/campaigns")
	switch {
	case !ok:
		problem(w, http.StatusNotFound, "no such path")
	case rest == "" && req.Method == http.MethodGet:
		c.list(w, req)
	default:
		number, action, _ := strings.Cut(strings.TrimPrefix(rest, "/"), "/")
		id, err := strconv.ParseUint(number, 10, 32)
		if err != nil {
			problem(w, http.StatusNotFound, "no such campaign")
			return
		}
		c.one(w, req, uint32(id), action)
	}
}

type view struct {
	ID      uint32 `json:"id"`
	Status  string `json:"status"`
	Version uint64 `json:"version"`
	MaxBid  int64  `json:"max_bid_micros"`
}

func (c *Control) list(w http.ResponseWriter, req *http.Request) {
	after, _ := strconv.ParseUint(req.URL.Query().Get("cursor"), 10, 32)
	wanted := req.URL.Query().Get("status")
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []view
	for id, one := range c.campaigns {
		if uint64(id) > after && (wanted == "" || one.Status == wanted) {
			found = append(found, view{id, one.Status, one.Version, one.MaxBid})
		}
	}
	slices.SortFunc(found, func(a, b view) int { return cmp.Compare(a.ID, b.ID) })
	out := map[string]any{"items": found}
	if len(found) > c.PageSize {
		out = map[string]any{"items": found[:c.PageSize], "next_cursor": strconv.FormatUint(uint64(found[c.PageSize-1].ID), 10)}
	}
	reply(w, http.StatusOK, out)
}

func (c *Control) one(w http.ResponseWriter, req *http.Request, id uint32, action string) {
	var body struct {
		MaxBid *int64 `json:"max_bid_micros"`
	}
	if req.Method == http.MethodPatch {
		d := json.NewDecoder(req.Body)
		d.DisallowUnknownFields()
		if err := d.Decode(&body); err != nil || body.MaxBid == nil {
			problem(w, http.StatusBadRequest, "want max_bid_micros")
			return
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	got := c.campaigns[id]
	if got == nil {
		problem(w, http.StatusNotFound, "no such campaign")
		return
	}
	if req.Method != http.MethodGet {
		match := strings.Trim(req.Header.Get("If-Match"), `"`)
		switch version, err := strconv.ParseUint(match, 10, 64); {
		case match == "":
			problem(w, http.StatusPreconditionRequired, "no If-Match")
			return
		case err != nil || version != got.Version:
			problem(w, http.StatusPreconditionFailed, "the version is old")
			return
		}
	}
	switch {
	case req.Method == http.MethodGet && action == "":
	case req.Method == http.MethodPatch && action == "":
		if *body.MaxBid != got.MaxBid {
			got.MaxBid, got.Version, got.Edits = *body.MaxBid, got.Version+1, got.Edits+1
			c.outbox++
		}
	case req.Method == http.MethodPost && action == "pause":
		if got.Status != "paused" {
			got.Status, got.PausedAt, got.Version = "paused", c.now(), got.Version+1
			c.outbox++
		}
	default:
		problem(w, http.StatusNotFound, "no such path")
		return
	}
	w.Header().Set("ETag", `"`+strconv.FormatUint(got.Version, 10)+`"`)
	reply(w, http.StatusOK, view{id, got.Status, got.Version, got.MaxBid})
}

func (c *Control) metrics(w http.ResponseWriter) {
	c.mu.Lock()
	value, ok := c.outbox, true
	c.mu.Unlock()
	if c.Published != nil {
		value, ok = c.Published(value)
	}
	_, _ = fmt.Fprint(w, "# TYPE control_outbox_published_id_other gauge\ncontrol_outbox_published_id_other 999999999\n")
	if ok {
		// As Prometheus writes large numbers.
		_, _ = fmt.Fprintf(w, "# TYPE control_outbox_published_id gauge\ncontrol_outbox_published_id %s\n",
			strconv.FormatFloat(float64(value), 'e', -1, 64))
	}
}

func problem(w http.ResponseWriter, code int, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	reply(w, code, map[string]any{"status": code, "detail": detail})
}

func reply(w http.ResponseWriter, code int, body any) {
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

// authorize checks the metadata of a gRPC call as docs/decisions/019, 14 says.
func authorize(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	switch values := md.Get("authorization"); {
	case len(values) == 1 && values[0] == "Bearer "+Key:
		return nil
	case len(values) == 1 && values[0] == "Bearer "+ClientKey:
		return status.Error(codes.PermissionDenied, "the key of a client")
	}
	return status.Error(codes.Unauthenticated, "no valid key")
}

// Serve is ControlAdmin on the listener; stop ends it.
func (c *Control) Serve(l net.Listener) (stop func()) {
	server := grpc.NewServer()
	dspv1.RegisterControlAdminServer(server, admin{c: c})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(l)
	}()
	return func() {
		server.Stop()
		<-done
	}
}

type admin struct {
	dspv1.UnimplementedControlAdminServer
	c *Control
}

func (a admin) ImportCampaigns(stream grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]) error {
	if err := authorize(stream.Context()); err != nil {
		return err
	}
	var list []*dspv1.Campaign
	for {
		m, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		list = append(list, m)
		if n := a.c.BreakImportAfter; n > 0 && len(list) >= n {
			if _, err := a.c.Import(stream.Context(), list); err != nil {
				return err
			}
			return status.Error(codes.InvalidArgument, "campaign refused by the test")
		}
	}
	summary, err := a.c.Import(stream.Context(), list)
	if err != nil {
		return err
	}
	return stream.SendAndClose(summary)
}
