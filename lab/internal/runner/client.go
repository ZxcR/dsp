package runner

import (
	"bytes"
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

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/truth"
)

const (
	// callLimit bounds one call of the control of the exchange and one reading
	// of the metrics.
	callLimit = 20 * time.Second
	// maxBody bounds an answer: the result of a long ramp is a few megabytes, a
	// trace up to 64 MiB.
	maxBody = 128 << 20
)

// web calls the admin addresses of the exchange and of the bidder.
type web struct{ client *http.Client }

func (w web) get(ctx context.Context, address string) ([]byte, error) {
	return w.call(ctx, http.MethodGet, address, nil, http.StatusOK)
}

func (w web) call(ctx context.Context, method, address string, body any, want int) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	var send io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		send = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, send)
	if err != nil {
		return nil, errors.New("the address of the admin port is wrong")
	}
	resp, err := w.client.Do(req)
	if err != nil {
		// The error of net/http quotes the address, which may hold a password.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, fmt.Errorf("%s %s: %w", method, req.URL.Path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, req.URL.Path, err)
	}
	if resp.StatusCode != want {
		var told struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(data, &told)
		return nil, fmt.Errorf("%s %s: status %d %s", method, req.URL.Path, resp.StatusCode, told.Error)
	}
	return data, nil
}

// exchangeClient is the control of lab exchange (see exchange.Manager.Routes).
type exchangeClient struct {
	web
	base string
}

func decode[T any](data []byte, err error) (T, error) {
	var out T
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return out, fmt.Errorf("unexpected answer: %w", err)
	}
	return out, nil
}

func (c exchangeClient) status(ctx context.Context) (exchange.Status, error) {
	return decode[exchange.Status](c.get(ctx, c.base+"/run"))
}

func (c exchangeClient) start(ctx context.Context, req exchange.Request) error {
	_, err := c.call(ctx, http.MethodPost, c.base+"/run", req, http.StatusAccepted)
	return err
}

func (c exchangeClient) stop(ctx context.Context) error {
	_, err := c.call(ctx, http.MethodPost, c.base+"/run/stop", nil, http.StatusAccepted)
	return err
}

func (c exchangeClient) result(ctx context.Context) (*exchange.Result, error) {
	return decode[*exchange.Result](c.get(ctx, c.base+"/run/result"))
}

func (c exchangeClient) lastRun(ctx context.Context) (uint64, error) {
	out, err := decode[struct {
		Run *uint64 `json:"run"`
	}](c.get(ctx, c.base+"/truth/last-run"))
	if err == nil && out.Run == nil {
		err = errors.New("the answer names no run")
	}
	if err != nil {
		return 0, err
	}
	return *out.Run, nil
}

func (c exchangeClient) totals(ctx context.Context, runID string) (*truth.Totals, error) {
	return decode[*truth.Totals](c.get(ctx, c.base+"/truth/totals?run_id="+url.QueryEscape(runID)))
}

// metrics are what lab reads of the bidder (TZ 6.1).
type metrics struct {
	cpu      float64 // process_cpu_seconds_total
	requests float64 // bidder_requests_total
	nobid    map[string]float64
}

// shed tells whether the series of the reason shed is there at all.
func (m metrics) shed() (float64, bool) {
	v, ok := m.nobid["shed"]
	return v, ok
}

// parseMetrics reads the text format of Prometheus.
func parseMetrics(text string) (metrics, error) {
	m := metrics{nobid: map[string]float64{}}
	var cpu, requests bool
	for line := range strings.Lines(text) {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		var name, labels, rest string
		if open := strings.IndexByte(line, '{'); open >= 0 {
			end := strings.LastIndexByte(line, '}')
			if end < open {
				continue
			}
			name, labels, rest = line[:open], line[open+1:end], line[end+1:]
		} else {
			name, rest, _ = strings.Cut(line, " ")
		}
		if name != "process_cpu_seconds_total" && name != "bidder_requests_total" && name != "bidder_nobid_total" {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return m, fmt.Errorf("metric %s has no value", name)
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil || !(v >= 0) {
			return m, fmt.Errorf("metric %s: not a count", name)
		}
		switch name {
		case "process_cpu_seconds_total":
			m.cpu, cpu = v, true
		case "bidder_requests_total":
			m.requests, requests = m.requests+v, true
		default:
			_, reason, _ := strings.Cut(labels, `reason="`)
			reason, _, _ = strings.Cut(reason, `"`)
			m.nobid[reason] += v
		}
	}
	switch {
	case !cpu:
		return m, errors.New("no metric process_cpu_seconds_total")
	case !requests:
		return m, errors.New("no metric bidder_requests_total")
	}
	return m, nil
}
