package catalog

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/config"
)

// The message of the largest campaign that can be saved fits into Kafka, whose
// limit is about 1 MB.
func TestLargestMessage(t *testing.T) {
	cfg, err := config.Load([]string{"DSP_CONFIG_DIR=../../../../configs"})
	if err != nil {
		t.Fatal(err)
	}
	long := func(prefix string, n int) string { return prefix + strings.Repeat("a", n-len(prefix)) }
	creative := CreativeFields{
		Width: 10000, Height: 10000,
		ImageURL:   long("https://c.example/", maxURLBytes),
		LandingURL: long("https://a.example/", maxURLBytes),
		ADomain:    strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("b", 61),
		ERID:       strings.Repeat("e", maxERIDBytes),
	}
	for range maxCategories {
		creative.IABCategories = append(creative.IABCategories, "IAB99-99")
	}
	creative.Normalize()
	if err := creative.Validate(); err != nil {
		t.Fatal(err)
	}

	// The targeting of a campaign comes in one body: fill it. A byte of JSON
	// gives at most a byte of the message; long names give almost exactly that.
	f := valid()
	f.Name = strings.Repeat("я", maxNameRunes)
	f.GoalPriceMicros, f.MaxBidMicros = MaxPriceMicros, MaxPriceMicros
	for {
		f.Targeting.OS = append(f.Targeting.OS, strings.Repeat("o", 64))
		data, err := json.Marshal(&f)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(data)) > cfg.Control.MaxBodyBytes {
			break
		}
	}
	if err := f.Validate(nil); err != nil {
		t.Fatal(err)
	}
	r := Record{
		Campaign:         Campaign{ID: 1<<31 - 1, AdvertiserID: 1<<31 - 1, Status: Active, Version: 1 << 62, Fields: f},
		Timezone:         "America/Argentina/ComodRivadavia",
		AdvertiserStatus: "active",
	}
	for i := range MaxCreatives {
		r.Creatives = append(r.Creatives,
			Creative{ID: 1<<31 - 1 - int32(i), Moderation: Approved, CreativeFields: creative})
	}
	size := proto.Size(&dspv1.CampaignUpdate{Update: &dspv1.CampaignUpdate_Upsert{Upsert: r.Proto()}})
	t.Logf("%d bytes", size)
	if size >= 900<<10 || size < MaxCreatives*2*maxURLBytes {
		t.Errorf("the message has %d bytes", size)
	}
}
