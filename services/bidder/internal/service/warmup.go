package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
)

// warmRequests is the size of the warm-up (TZ 6.1, "Запуск и остановка").
const warmRequests = 1000

// warmer answers a request of the warm-up; *httpapi.Handler is one.
type warmer interface {
	Warm(ctx context.Context, exchange string, body io.Reader, encoding string) int
}

// warmUp sends requests made after the campaigns of s through the code of the
// requests, so that the first ones of an exchange do not pay for a cold start.
// Each body is made just before it is sent: nothing of the warm-up is kept.
// It returns the requests sent and those answered with bids.
func warmUp(ctx context.Context, w warmer, s *dspv1.Snapshot, exchanges []config.Exchange) (sent, bids int) {
	enabled := slices.DeleteFunc(slices.Clone(exchanges), func(e config.Exchange) bool { return !e.Enabled })
	if len(enabled) == 0 {
		return 0, 0
	}
	campaigns := s.GetCampaigns()
	var packed bytes.Buffer
	zip := gzip.NewWriter(&packed)
	for i := range warmRequests {
		if ctx.Err() != nil {
			break
		}
		var c *dspv1.Campaign
		if len(campaigns) > 0 {
			c = campaigns[i*len(campaigns)/warmRequests]
		}
		exchange := enabled[i%len(enabled)]
		if ids := c.GetTargeting().GetExchangeIds(); len(ids) > 0 {
			if n := slices.IndexFunc(enabled, func(e config.Exchange) bool { return slices.Contains(ids, uint32(e.ID)) }); n >= 0 {
				exchange = enabled[n]
			}
		}
		body, err := warmBody(c, i)
		if err != nil {
			break // strings and numbers always encode
		}
		encoding := ""
		if i%4 == 3 { // gzip has code of its own to warm
			packed.Reset()
			zip.Reset(&packed)
			_, _ = zip.Write(body) // into memory
			_ = zip.Close()
			body, encoding = packed.Bytes(), "gzip"
		}
		sent++
		if w.Warm(ctx, exchange.Name, bytes.NewReader(body), encoding) == http.StatusOK {
			bids++
		}
	}
	return sent, bids
}

func first[T any](s []T) (v T) {
	if len(s) > 0 {
		v = s[0]
	}
	return v
}

// warmBody is a request that the campaign accepts, as far as its targeting
// tells; c may be nil.
func warmBody(c *dspv1.Campaign, i int) ([]byte, error) {
	t := c.GetTargeting()
	creative := first(c.GetCreatives())
	width, height := creative.GetWidth(), creative.GetHeight()
	if width == 0 || height == 0 {
		width, height = 300, 250
	}
	type object = map[string]any
	return json.Marshal(object{
		"id": "warmup", "at": 1 + i%2,
		"imp":  []object{{"id": "1", "banner": object{"w": width, "h": height}}},
		"site": object{"domain": "warmup.invalid", "cat": t.GetIabCategories()},
		"device": object{
			"geo":        object{"region": first(t.GetRegions())},
			"devicetype": first(t.GetDeviceTypes()),
			"os":         first(t.GetOs()),
			"language":   first(t.GetLanguages()),
		},
		"user": object{"buyeruid": "00000000000000000000000000000001"},
	})
}
