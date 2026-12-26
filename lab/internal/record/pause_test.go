package record

import (
	"strconv"
	"strings"
	"testing"
)

const at = int64(1_000_000_000) // the answer of the pause, microseconds

// paused is a run of updates that passes: two campaigns, the limit of 10 s.
func paused() *Record {
	r := good()
	r.Format, r.Verify, r.Limits.PauseSMax = Format, []string{"pause"}, ptr(10)
	one := func(id uint32) PausedCampaign {
		return PausedCampaign{ID: id, AckUs: at, BidsBefore: 100, BidsWithin: 3, LastBidUs: at + 2_000_000, EditsAfter: 1}
	}
	r.Control = &Control{
		Edits: &Edits{PerSecond: 200, Scheduled: 100, Done: 100},
		Pause: &Pause{
			Asked: 2, Read: true, Campaigns: []PausedCampaign{one(1), one(2)},
			LastSentUs: at + 60_000_000, LastBidUs: at + 60_000_000,
		},
	}
	return r
}

func TestPause(t *testing.T) {
	t.Parallel()
	got := Verify(paused(), "pause")
	if len(got) != 1 || got[0].Status != OK || !strings.Contains(got[0].Detail, "худшая 2.000 с, средняя 2.000 с") {
		t.Fatal(got)
	}
	for name, tc := range map[string]struct {
		spoil func(r *Record)
		want  string // "" passes
	}{
		"a bid on the limit": {func(r *Record) { r.Control.Pause.Campaigns[1].LastBidUs = at + 10_000_000 }, ""},
		"a bid just after the limit": {func(r *Record) {
			c := &r.Control.Pause.Campaigns[1]
			c.LastBidUs, c.BidsAfter, c.LateBidID = at+10_000_001, 1, "0123abc"
		}, "кампания 2, bid_id 0123abc, через 10.000 с"},
		"a late bid that the counts miss": {func(r *Record) { r.Control.Pause.Campaigns[0].LastBidUs = at + 10_000_001 },
			"позже предела"},
		"a count without the time": {func(r *Record) { r.Control.Pause.Campaigns[0].BidsAfter = 1 }, "позже предела"},
		"no answer of the pause": {func(r *Record) { r.Control.Pause.Campaigns[0].AckUs = 0 },
			"пауза без ответа API у 1"},
		"no answer at all": {func(r *Record) {
			r.Control.Pause.Campaigns[0].AckUs, r.Control.Pause.Campaigns[1].AckUs = 0, 0
		}, "пауза без ответа API у 2"},
		"a campaign without bids": {func(r *Record) {
			c := &r.Control.Pause.Campaigns[0]
			c.BidsBefore, c.BidsWithin, c.LastBidUs = 0, 0, 0
		}, "не ставили до паузы 1"},
		"fewer than asked": {func(r *Record) { r.Control.Pause.Asked = 3 }, "остановлено кампаний 2 из 3"},
		"nothing asked":    {func(r *Record) { r.Control.Pause.Asked = 0 }, "из 0"},
		"none paused":      {func(r *Record) { r.Control.Pause.Campaigns = nil }, "ни одна кампания"},
		"the load ends on the limit": {func(r *Record) { r.Control.Pause.LastSentUs = at + 10_000_000 },
			"раньше предела"},
		"no bid after the limit": {func(r *Record) { r.Control.Pause.LastBidUs = at + 10_000_000 }, "раньше предела"},
		"bids not read":          {func(r *Record) { r.Control.Pause.Read = false }, "не прочитаны"},
		"the pause did not happen": {func(r *Record) { r.Control.Pause.Error = "top not read" },
			"пауза не проверена: top not read"},
		"no pause in the record":   {func(r *Record) { r.Control.Pause = nil }, "нет данных о паузе"},
		"no control in the record": {func(r *Record) { r.Control = nil }, "нет данных о паузе"},
		"no limit":                 {func(r *Record) { r.Limits.PauseSMax = nil }, "pause_s_max"},
		"no edit after the pause": {func(r *Record) { r.Control.Pause.Campaigns[0].EditsAfter = 0 },
			"ни одной принятой правки у 1"},
		"an invalid answer after the limit": {func(r *Record) { r.Control.Pause.InvalidSentUs = at + 10_000_001 },
			"invalid"},
		"an invalid answer before the limit": {func(r *Record) { r.Control.Pause.InvalidSentUs = at + 10_000_000 }, ""},
		"no bid in the run":                  {func(r *Record) { r.Exchange.Total.Won = 0 }, "ни одной ставки"},
	} {
		r := paused()
		tc.spoil(r)
		got := Verify(r, "pause")[0]
		if tc.want == "" && got.Status != OK {
			t.Error(name, got)
		}
		if tc.want != "" && (got.Status != Failed || !strings.Contains(got.Detail, tc.want) || Verify(r, "").Passed()) {
			t.Error(name, got)
		}
	}
	// Without edits no edit is asked for.
	r := paused()
	r.Control.Edits, r.Control.Pause.Campaigns[0].EditsAfter = nil, 0
	if got := Verify(r, "pause")[0]; got.Status != OK {
		t.Error(got)
	}
}

// A run of an older lab paused nothing: it says so and stays what it was, and
// compare takes it.
func TestPauseOfAnOldRecord(t *testing.T) {
	t.Parallel()
	var base, variant []*Record
	for i := range 3 {
		for k, side := range []*[]*Record{&base, &variant} {
			r := good()
			r.RunID = strconv.Itoa(2*i + k + 1)
			r.Format, r.Verify, r.LogsSearched = 1, []string{"latency", "valid", "pause"}, true
			*side = append(*side, r)
		}
	}
	got := Verify(base[0], "")
	if !got.Passed() || got[3].Name != "pause" || got[3].Status != Skipped {
		t.Fatal(got)
	}
	compared, err := Compare(base, variant)
	if err != nil || len(compared.Used) != 3 {
		t.Fatal(compared.Used, compared.Dropped, err)
	}
}

// Requests without an answer are a remark of the check, not a failure of it.
func TestUnansweredIsARemark(t *testing.T) {
	t.Parallel()
	r := paused()
	if got := Verify(r, "pause")[0]; strings.Contains(got.Detail, "без ответа:") {
		t.Error(got)
	}
	r.Control.Pause.UnansweredAfter = 17
	if got := Verify(r, "pause")[0]; got.Status != OK || !strings.Contains(got.Detail, "запросов без ответа: 17,") {
		t.Error(got)
	}
}
