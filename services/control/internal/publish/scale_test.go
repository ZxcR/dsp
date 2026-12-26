package publish_test

import (
	"os"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/bizclock"
	"dsp-lab/services/control/internal/publish"
)

// below returns the share of observations of a histogram up to the bound.
func below(h *dto.Histogram, bound float64) float64 {
	var n uint64
	for _, b := range h.GetBucket() {
		if b.GetUpperBound() <= bound {
			n = b.GetCumulativeCount()
		}
	}
	return float64(n) / float64(h.GetSampleCount())
}

// The thresholds of TZ 12 for 50 000 campaigns. A measurement, not a check of
// every run: DSP_CONTROL_SCALE=1, without -race.
func TestScale(t *testing.T) {
	if os.Getenv("DSP_CONTROL_SCALE") == "" {
		t.Skip("set DSP_CONTROL_SCALE=1 to measure with 50 000 campaigns")
	}
	const campaigns, advertisers = 50_000, 2000
	s := newStand(t)
	p := s.publisher(func(o *publish.Options) { o.Timing = publish.DefaultTiming(); o.Heartbeat = time.Second })
	wait(t, "leader", p.leads)
	client := importing(t, s.pool, 1000)
	all := make([]*dspv1.Campaign, campaigns)
	for i := range all {
		c := imported(uint32(i+1), uint32(i%advertisers+1))
		second := proto.CloneOf(c.Creatives[0])
		second.Id++
		c.Creatives = append(c.Creatives, second)
		all[i] = c
	}
	start := time.Now()
	got, err := send(t, client, all...)
	if err != nil {
		t.Fatal(err)
	}
	written := time.Since(start)
	wait(t, "publication", func() bool { return p.watermark() >= int64(got.LastUpdateId) })
	published := time.Since(start)
	t.Logf("import of %d campaigns: written in %v, published in %v", got.Imported, written, published)
	if published > 2*time.Minute {
		t.Error("the import takes more than 2 minutes")
	}

	start = time.Now()
	again, err := send(t, client, all...)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the same import again: %d written, %v", again.Imported, time.Since(start))

	f := newFiles(t)
	w, metrics := s.writer(f, bizclock.Settings{})
	start = time.Now()
	write(t, w)
	took := time.Since(start)
	t.Logf("snapshot of %v campaigns: %v, %v bytes",
		metric(t, metrics, "control_snapshot_campaigns").GetGauge().GetValue(), took,
		metric(t, metrics, "control_snapshot_bytes").GetGauge().GetValue())
	if took > 10*time.Second {
		t.Error("the snapshot takes more than 10 s")
	}

	// From the saving through the API to Kafka, one change at a time.
	before := metric(t, p.metrics, "control_outbox_publish_delay_seconds").GetHistogram()
	c := s.live(s.campaign(s.advertiser()))
	var worst time.Duration
	const changes = 200
	for i := range changes {
		action := "pause"
		if i%2 == 1 {
			action = "resume"
		}
		c = s.post(c, action)
		saved, last := time.Now(), s.lastID()
		wait(t, "the change", func() bool { return p.watermark() >= last })
		worst = max(worst, time.Since(saved))
	}
	after := metric(t, p.metrics, "control_outbox_publish_delay_seconds").GetHistogram()
	diff := &dto.Histogram{SampleCount: new(after.GetSampleCount() - before.GetSampleCount())}
	for i, b := range after.GetBucket() {
		diff.Bucket = append(diff.Bucket, &dto.Bucket{UpperBound: b.UpperBound,
			CumulativeCount: new(b.GetCumulativeCount() - before.GetBucket()[i].GetCumulativeCount())})
	}
	t.Logf("%d changes by the API: share confirmed within 0.1 s %.3f, 0.25 s %.3f, 2 s %.3f; "+
		"the watermark at the latest %v after the answer", diff.GetSampleCount(), below(diff, 0.1),
		below(diff, 0.25), below(diff, 2), worst)
	if below(diff, 2) < 0.95 {
		t.Error("p95 is above 2 s")
	}
}
