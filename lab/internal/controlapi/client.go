// Package controlapi is how lab calls control: the import of campaigns, the
// public API and the metric that tells that changes reached Kafka. It knows
// only api/ and gen/. The key of the administrator is sent in the header of HTTP
// and in the metadata of gRPC and appears in no error.
package controlapi

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// The settings of the connection; the stand gives the addresses (task 207).
const (
	GRPCSetting  = "DSP_LAB_CONTROL_GRPC"
	URLSetting   = "DSP_LAB_CONTROL_URL"
	AdminSetting = "DSP_LAB_CONTROL_ADMIN_URL"
	KeySetting   = "DSP_LAB_CONTROL_KEY"

	defaultGRPC  = "127.0.0.1:18081"
	defaultURL   = "http://127.0.0.1:18080"
	defaultAdmin = "http://127.0.0.1:19092"
)

// Settings are the variables above.
var Settings = []string{GRPCSetting, URLSetting, AdminSetting, KeySetting}

const (
	// CallLimit bounds one request of the API and one reading of the metrics.
	CallLimit = 10 * time.Second
	// importLimit bounds one import: 50 000 campaigns took 17 s.
	importLimit = 5 * time.Minute
	// deliveryLimit is the wait for the changes to reach Kafka. A new holder of
	// the publisher is silent for 4 s.
	deliveryLimit = 3 * time.Minute
	deliveryPoll  = 200 * time.Millisecond
	// publishedMetric: all records of the outbox up to it are in Kafka. Only
	// the instance that publishes sets it.
	publishedMetric = "control_outbox_published_id"
	maxBody         = 16 << 20
	// keyHint is what to look at when control refuses the key.
	keyHint = "check CONTROL_ADMIN_KEY in the file of secrets and that control was restarted with it"
)

// Importer sends the campaigns to ControlAdmin.ImportCampaigns.
type Importer func(ctx context.Context, list []*dspv1.Campaign) (*dspv1.ImportSummary, error)

// Client of one control.
type Client struct {
	URL, Admin string
	Import     Importer
	HTTP       *http.Client
	key        string
}

// New makes a client of the settings. transport carries the requests of both
// HTTP addresses.
func New(environ []string, transport http.RoundTripper) *Client {
	get := func(name string) string {
		value := ""
		for _, entry := range environ {
			if n, v, _ := strings.Cut(entry, "="); n == name {
				value = v
			}
		}
		return value
	}
	return &Client{
		URL:    strings.TrimSuffix(cmp.Or(get(URLSetting), defaultURL), "/"),
		Admin:  strings.TrimSuffix(cmp.Or(get(AdminSetting), defaultAdmin), "/"),
		Import: GRPC(cmp.Or(get(GRPCSetting), defaultGRPC), get(KeySetting)),
		key:    get(KeySetting),
		// A redirect would take the key to another address.
		HTTP: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
}

// ImportCampaigns sends the campaigns within the limit of an import.
func (c *Client) ImportCampaigns(ctx context.Context, list []*dspv1.Campaign) (*dspv1.ImportSummary, error) {
	ctx, cancel := context.WithTimeout(ctx, importLimit)
	defer cancel()
	return c.Import(ctx, list)
}

// Ready tells what is missing before anything is sent.
func (c *Client) Ready() error {
	if c.key == "" {
		return errors.New(KeySetting + " is not set: the key of the administrator of control")
	}
	if strings.ContainsFunc(c.key, func(r rune) bool { return r < ' ' || r > '~' }) {
		return errors.New(KeySetting + " holds characters that a header cannot carry")
	}
	return nil
}

// GRPC is the Importer of the address of ControlAdmin with the key of the
// administrator, without TLS: the port is published on 127.0.0.1 only. A refused
// import is not sent again.
func GRPC(address, key string) Importer {
	return func(ctx context.Context, list []*dspv1.Campaign) (*dspv1.ImportSummary, error) {
		conn, err := grpc.NewClient("passthrough:///"+address,
			grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
		if err != nil {
			return nil, fmt.Errorf("import to control at %s: %w", address, err)
		}
		defer func() { _ = conn.Close() }()
		// The new metadata replaces any of ctx: control takes exactly one value.
		ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+key))
		stream, err := dspv1.NewControlAdminClient(conn).ImportCampaigns(ctx)
		if err != nil {
			return nil, importError(address, key, "failed", err)
		}
		sent := 0
		for _, campaign := range list {
			// A failed send tells nothing, a refusal of the key among the
			// reasons: the reason is in CloseAndRecv.
			if stream.Send(campaign) != nil {
				break
			}
			sent++
		}
		summary, err := stream.CloseAndRecv()
		if err != nil {
			return nil, importError(address, key, fmt.Sprintf("broke off after %d of %d campaigns were sent; "+
				"the batches written before stay", sent, len(list)), err)
		}
		if sent != len(list) {
			return nil, fmt.Errorf("import to control at %s: it ended after %d of %d campaigns", address, sent, len(list))
		}
		return summary, nil
	}
}

// importError explains the status of a failed import. control may quote what it
// was sent: the key is taken out.
func importError(address, key, what string, err error) error {
	switch code := status.Code(err); code {
	case codes.Unauthenticated, codes.PermissionDenied:
		// Refused before the first campaign: nothing was written.
		return fmt.Errorf("import to control at %s: the key of %s is refused (%s): %s", address, KeySetting, code, keyHint)
	case codes.Unavailable:
		what += " (control is not up, still starting or without its database; the key was not refused)"
	}
	if key != "" && strings.Contains(err.Error(), key) {
		err = errors.New(strings.ReplaceAll(err.Error(), key, "***"))
	}
	return fmt.Errorf("import to control at %s %s: %w", address, what, err)
}

// WaitPublished returns when all records of the outbox up to id are in Kafka.
// Without the metric nothing is known: it is waited for, never taken as done.
func (c *Client) WaitPublished(ctx context.Context, id uint64) error {
	if id == 0 {
		return nil // control has never written a change
	}
	ctx, cancel := context.WithTimeout(ctx, deliveryLimit)
	defer cancel()
	timer := time.NewTimer(0)
	defer timer.Stop()
	last := "no reading"
	for {
		select {
		case <-timer.C:
		case <-ctx.Done():
			return fmt.Errorf("the changes up to %d did not reach Kafka (%s): %w", id, last, ctx.Err())
		}
		published, found, err := c.published(ctx)
		switch {
		case err != nil:
			// The end of the wait itself must not hide the last reading.
			if ctx.Err() == nil {
				last = err.Error()
			}
		case !found:
			last = "control shows no " + publishedMetric
		case published >= id:
			return nil
		default:
			last = fmt.Sprintf("%s is %d", publishedMetric, published)
		}
		timer.Reset(deliveryPoll)
	}
}

func (c *Client) published(ctx context.Context) (uint64, bool, error) {
	status, data, err := c.send(ctx, http.MethodGet, c.Admin+"/metrics", "", nil, false)
	if err != nil {
		return 0, false, err
	}
	if status != http.StatusOK {
		return 0, false, fmt.Errorf("metrics of control: status %d", status)
	}
	most, found := 0.0, false
	for line := range strings.Lines(string(data)) {
		rest, ok := strings.CutPrefix(line, publishedMetric)
		if !ok || rest == "" || (rest[0] != ' ' && rest[0] != '{') {
			continue
		}
		if rest[0] == '{' {
			_, rest, _ = strings.Cut(rest, "}")
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return 0, false, errors.New("metrics of control: " + publishedMetric + " has no value")
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil || !(v >= 0 && v < 1<<63) {
			return 0, false, errors.New("metrics of control: " + publishedMetric + " is not a number of a record")
		}
		most, found = max(most, v), true
	}
	return uint64(most), found, nil
}

// Campaign is what lab reads of a campaign of the API.
type Campaign struct {
	ID      uint32 `json:"id"`
	Status  string `json:"status"`
	Version uint64 `json:"version"`
}

// StatusError is an answer of the API that is not a success.
type StatusError struct {
	Method, Path string
	Status       int
	Detail       string
}

func (e *StatusError) Error() string {
	text := fmt.Sprintf("control: %s %s: status %d %s", e.Method, e.Path, e.Status, e.Detail)
	if e.Status == http.StatusUnauthorized || e.Status == http.StatusForbidden {
		text += ": the key of " + KeySetting + " is refused: " + keyHint
	}
	return text
}

// Status is the status of a StatusError, 0 of any other error.
func Status(err error) int {
	var e *StatusError
	if errors.As(err, &e) {
		return e.Status
	}
	return 0
}

// Campaign reads one campaign.
func (c *Client) Campaign(ctx context.Context, id uint32) (Campaign, error) {
	var out Campaign
	err := c.call(ctx, http.MethodGet, campaignPath(id), "", nil, &out)
	if err == nil && (out.ID != id || out.Version == 0) {
		err = fmt.Errorf("control: campaign %d: the answer names campaign %d of version %d", id, out.ID, out.Version)
	}
	return out, err
}

// List reads one page of the campaigns of the status; next is "" on the last.
func (c *Client) List(ctx context.Context, status, cursor string) (items []Campaign, next string, err error) {
	query := url.Values{"status": {status}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var out struct {
		Items []Campaign `json:"items"`
		Next  string     `json:"next_cursor"`
	}
	err = c.call(ctx, http.MethodGet, "/v1/campaigns?"+query.Encode(), "", nil, &out)
	if err == nil && out.Next != "" && out.Next == cursor {
		err = errors.New("control: the list of campaigns does not move on")
	}
	return out.Items, out.Next, err
}

// SetMaxBid changes max_bid_micros of the version of the campaign.
func (c *Client) SetMaxBid(ctx context.Context, id uint32, version uint64, micros int64) (Campaign, error) {
	return c.change(ctx, http.MethodPatch, campaignPath(id), id, version,
		map[string]int64{"max_bid_micros": micros})
}

// Pause stops the campaign.
func (c *Client) Pause(ctx context.Context, id uint32, version uint64) (Campaign, error) {
	out, err := c.change(ctx, http.MethodPost, campaignPath(id)+"/pause", id, version, nil)
	if err == nil && out.Status != "paused" {
		err = fmt.Errorf("control: pause of campaign %d: it is %q", id, out.Status)
	}
	return out, err
}

func (c *Client) change(ctx context.Context, method, path string, id uint32, version uint64, body any) (Campaign, error) {
	var out Campaign
	err := c.call(ctx, method, path, `"`+strconv.FormatUint(version, 10)+`"`, body, &out)
	if err == nil && (out.ID != id || out.Version < version) {
		err = fmt.Errorf("control: %s %s: the answer names campaign %d of version %d", method, path, out.ID, out.Version)
	}
	return out, err
}

func campaignPath(id uint32) string { return "/v1/campaigns/" + strconv.FormatUint(uint64(id), 10) }

func (c *Client) call(ctx context.Context, method, path, ifMatch string, body, into any) error {
	status, data, err := c.send(ctx, method, c.URL+path, ifMatch, body, true)
	if err != nil {
		return err
	}
	bare, _, _ := strings.Cut(path, "?")
	if status != http.StatusOK {
		var problem struct {
			Title  string `json:"title"`
			Detail string `json:"detail"`
		}
		_ = json.Unmarshal(data, &problem)
		detail := strings.TrimSpace(problem.Title + " " + problem.Detail)
		if c.key != "" {
			detail = strings.ReplaceAll(detail, c.key, "***")
		}
		return &StatusError{Method: method, Path: bare, Status: status, Detail: detail[:min(len(detail), 200)]}
	}
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("control: %s %s: unexpected answer: %w", method, bare, err)
	}
	return nil
}

func (c *Client) send(ctx context.Context, method, address, ifMatch string, body any, auth bool) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, CallLimit)
	defer cancel()
	var send io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		send = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, send)
	if err != nil {
		return 0, nil, errors.New("control: its address is wrong")
	}
	if auth {
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	if ifMatch != "" {
		req.Header.Set("If-Match", ifMatch)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		// The error of net/http quotes the address, which may hold a password.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, nil, fmt.Errorf("control: %s %s: %w", method, req.URL.Path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return 0, nil, fmt.Errorf("control: %s %s: %w", method, req.URL.Path, err)
	}
	return resp.StatusCode, data, nil
}
