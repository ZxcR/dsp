package snapshot_test

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/blob"
	"dsp-lab/services/bidder/internal/snapshot"
	"dsp-lab/services/bidder/internal/targeting"
)

// The sample that control writes and bidder reads, without either importing the
// other. control rewrites it; here it is only read.
func TestSampleOfControl(t *testing.T) {
	store, err := blob.NewDir("../../../../testdata/contracts/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	got, err := snapshot.Load(context.Background(), store, snapshot.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	// The times of the writing differ from one rewriting of the sample to the
	// next: only their relation is fixed.
	if got.GetCreatedMs() <= 0 || got.GetVersion() < uint64(got.GetCreatedMs()) {
		t.Error("version", got.GetVersion(), "created", got.GetCreatedMs())
	}
	want := &dspv1.Snapshot{
		Version: got.GetVersion(), CreatedMs: got.GetCreatedMs(),
		Campaigns: []*dspv1.Campaign{{
			Id: 1, AdvertiserId: 7, Active: true, Goal: dspv1.Goal_GOAL_CPC, GoalPriceMicros: 5_000_000,
			MaxBidMicros: 100_000, DailyBudgetMicros: 1_000_000_000, TotalBudgetMicros: 9_000_000_000,
			StartsMs: 1_767_225_600_000, EndsMs: 1_798_761_600_000, FreqCount: 3, FreqHours: 24,
			Timezone: "Europe/Moscow", PacingAsap: true, Version: 4,
			Targeting: &dspv1.Targeting{
				Regions: []string{"RU-MOW"}, DeviceTypes: []uint32{4}, Os: []string{"Android"}, Languages: []string{"ru"},
				IabCategories: []string{"IAB1"}, ExchangeIds: []uint32{1}, Hours: []uint32{0, 167},
				DomainsAllow: []string{"a.example"}, DomainsDeny: []string{"b.example"},
				SegmentsAny: []uint32{11}, SegmentsNone: []uint32{12},
			},
			Creatives: []*dspv1.Creative{{
				Id: 2, Width: 300, Height: 250, ImageUrl: "https://cdn.example/a.jpg",
				LandingUrl: "https://adv.example/", Adomain: "adv.example", IabCategories: []string{"IAB1-1"}, Erid: "e1",
			}},
		}},
		// One offset for each partition of the topic: the freshness is judged
		// by these partitions.
		Offsets:    []*dspv1.PartitionOffset{{Partition: 0}, {Partition: 1}, {Partition: 2}},
		KillSwitch: &dspv1.KillSwitch{On: true, Version: 2},
	}
	for i, o := range got.GetOffsets() {
		if i < len(want.Offsets) {
			want.Offsets[i].NextOffset = o.GetNextOffset()
		}
	}
	if !proto.Equal(got, want) {
		t.Errorf("read %v\nwant %v", got, want)
	}
	if index, skipped := targeting.Build(got.GetCampaigns()); index.Len() != 1 || len(skipped) != 0 {
		t.Error("the index leaves it out", skipped)
	}
}
