package api_test

import (
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	dto "github.com/prometheus/client_model/go"

	"dsp-lab/services/control/internal/api"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/keys"
)

func TestLifeOfACampaign(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("Asia/Kolkata")
	if adv.Currency != "RUB" || adv.Status != "active" || adv.Timezone != "Asia/Kolkata" {
		t.Fatalf("%+v", adv)
	}
	owner, _ := s.key(adv.ID)

	r := s.do(owner, "POST", "/v1/campaigns", "", campaignJSON(adv.ID))
	if r.status != 201 || r.header.Get("ETag") != `"1"` || r.header.Get("Location") == "" {
		t.Fatalf("%d %v %s", r.status, r.header, r.body)
	}
	c := ok[catalog.Campaign](s, 200, owner, "GET", r.header.Get("Location"), "", "")
	if c.Status != "draft" || c.Version != 1 || c.Pacing != "even" || c.TotalBudgetMicros != nil || len(c.Creatives) != 0 {
		t.Fatalf("%+v", c)
	}
	m := s.checkOutbox(c.ID)
	if m.Active || m.DailyBudgetMicros != 5000000 || m.Timezone != "Asia/Kolkata" {
		t.Fatalf("%v", m)
	}

	path := campaignPath(c.ID)
	// Running without an approved creative: not active for the bidder.
	got := ok[catalog.Campaign](s, 200, owner, "POST", path+"/resume", tag(1), "")
	if got.Status != "active" || got.Version != 2 || s.checkOutbox(c.ID).Active {
		t.Fatalf("%+v", got)
	}
	r = s.do(owner, "POST", path+"/creatives", "2", creativeJSON) // without quotes too
	if r.status != 201 || r.header.Get("ETag") != `"3"` {
		t.Fatalf("%d %s", r.status, r.body)
	}
	creative := ok[catalog.Campaign](s, 200, owner, "GET", path, "", "").Creatives[0]
	if creative.Moderation != "pending" || len(s.checkOutbox(c.ID).Creatives) != 0 {
		t.Fatalf("%+v", creative)
	}

	moderate := fmt.Sprintf("/v1/creatives/%d/moderate", creative.ID)
	approved := ok[catalog.Creative](s, 200, adminKey, "POST", moderate, tag(3), `{"status":"approved"}`)
	if approved.Moderation != "approved" {
		t.Fatalf("%+v", approved)
	}
	if m := s.checkOutbox(c.ID); !m.Active || len(m.Creatives) != 1 || m.Version != 4 {
		t.Fatalf("%v", m)
	}

	got = ok[catalog.Campaign](s, 200, owner, "PATCH", path, tag(4),
		`{"name":"new","total_budget_micros":9000000,"freq_count":3,"freq_hours":24,"ends_at":"2030-02-01T00:00:00.5Z",`+
			`"targeting":{"regions":["R1"],"domains_deny":["Bad.Example"]}}`)
	if got.Name != "new" || *got.TotalBudgetMicros != 9000000 || got.DailyBudgetMicros != 5000000 ||
		got.Targeting.DomainsDeny[0] != "bad.example" || got.Version != 5 {
		t.Fatalf("%+v", got)
	}
	s.checkOutbox(c.ID)
	// null clears, an absent field stays, targeting is replaced as a whole.
	got = ok[catalog.Campaign](s, 200, owner, "PATCH", path, tag(5),
		`{"total_budget_micros":null,"ends_at":null,"freq_count":null,"freq_hours":null,"targeting":{"hours":[5]}}`)
	if got.TotalBudgetMicros != nil || got.EndsAt != nil || got.FreqCount != nil || got.Name != "new" ||
		got.Targeting.Regions != nil || got.Targeting.DomainsDeny != nil || !slices.Equal(got.Targeting.Hours, []uint32{5}) {
		t.Fatalf("%+v", got)
	}
	s.checkOutbox(c.ID)

	// What changes nothing writes nothing.
	for _, same := range []reply{
		s.do(owner, "PATCH", path, tag(6), `{}`),
		s.do(owner, "PATCH", path, tag(6), `{"name":"new","targeting":{"hours":[5]}}`),
		s.do(owner, "POST", path+"/resume", tag(6), ""),
		s.do(adminKey, "POST", moderate, tag(6), `{"status":"approved"}`),
	} {
		if same.status != 200 || same.header.Get("ETag") != `"6"` {
			t.Fatalf("%d %s", same.status, same.body)
		}
	}
	if n := s.count("SELECT count(*) FROM audit_log WHERE entity = 'campaign'"); n != 6 {
		t.Fatalf("%d records of audit_log", n)
	}

	ok[catalog.Campaign](s, 200, owner, "POST", path+"/pause", tag(6), "")
	if s.checkOutbox(c.ID).Active {
		t.Fatal("paused but active")
	}
	ok[catalog.Campaign](s, 200, owner, "POST", path+"/resume", tag(7), "")
	ok[catalog.Creative](s, 200, adminKey, "POST", moderate, tag(8), `{"status":"rejected"}`)
	if m := s.checkOutbox(c.ID); m.Active || len(m.Creatives) != 0 {
		t.Fatalf("%v", m)
	}
	ok[catalog.Creative](s, 200, adminKey, "POST", moderate, tag(9), `{"status":"approved"}`)

	got = ok[catalog.Campaign](s, 200, owner, "PATCH", path, tag(10), `{"status":"archived"}`)
	if m := s.checkOutbox(c.ID); got.Status != "archived" || m.Active || m.Version != 11 {
		t.Fatalf("%+v %v", got, m)
	}
	for _, r := range []reply{
		s.do(owner, "PATCH", path, tag(11), `{"name":"x"}`),
		s.do(owner, "POST", path+"/resume", tag(11), ""),
		s.do(owner, "POST", path+"/pause", tag(11), ""),
		s.do(owner, "POST", path+"/creatives", tag(11), creativeJSON),
		s.do(adminKey, "POST", moderate, tag(11), `{"status":"rejected"}`),
	} {
		if r.status != 409 {
			t.Errorf("a change of the archive: %d %s", r.status, r.body)
		}
	}
	s.checkOutbox(c.ID)

	// The audit has the state before and after, and who made the change.
	var before, after string
	var keyed bool
	err := s.pool.QueryRow(t.Context(), `SELECT before->>'status', after->>'status', api_key_id IS NOT NULL
FROM audit_log WHERE entity = 'campaign' ORDER BY id DESC LIMIT 1`).Scan(&before, &after, &keyed)
	if err != nil || before != "active" || after != "archived" || !keyed {
		t.Fatal(before, after, keyed, err)
	}
}

func TestAccess(t *testing.T) {
	s := newStand(t)
	mine, theirs := s.advertiser("UTC"), s.advertiser("UTC")
	myKey, _ := s.key(mine.ID)
	revoked, revokedID := s.key(mine.ID)
	if err := keys.Revoke(t.Context(), s.pool, revokedID); err != nil {
		t.Fatal(err)
	}
	foreign := s.campaign(theirs.ID)
	own := s.campaign(mine.ID)
	creative := ok[catalog.Creative](s, 201, adminKey, "POST", campaignPath(foreign.ID)+"/creatives", tag(1), creativeJSON)
	segment := ok[api.Segment](s, 201, adminKey, "POST", "/v1/segments", "",
		fmt.Sprintf(`{"advertiser_id":%d,"name":"s","source":"upload"}`, theirs.ID))
	outbox := s.count("SELECT count(*) FROM outbox")
	audit := s.count("SELECT count(*) FROM audit_log")

	all := []struct{ method, path, body string }{
		{"POST", "/v1/advertisers", `{"name":"x"}`},
		{"GET", fmt.Sprintf("/v1/advertisers/%d", theirs.ID), ""},
		{"POST", fmt.Sprintf("/v1/advertisers/%d/topups", theirs.ID), ""},
		{"POST", "/v1/campaigns", campaignJSON(theirs.ID)},
		{"GET", fmt.Sprintf("/v1/campaigns?advertiser_id=%d", theirs.ID), ""},
		{"GET", campaignPath(foreign.ID), ""},
		{"PATCH", campaignPath(foreign.ID), `{"name":"x"}`},
		{"POST", campaignPath(foreign.ID) + "/pause", ""},
		{"POST", campaignPath(foreign.ID) + "/resume", ""},
		{"POST", campaignPath(foreign.ID) + "/creatives", creativeJSON},
		{"GET", campaignPath(foreign.ID) + "/stats", ""},
		{"POST", fmt.Sprintf("/v1/creatives/%d/moderate", creative.ID), `{"status":"approved"}`},
		{"POST", "/v1/segments", fmt.Sprintf(`{"advertiser_id":%d,"name":"x","source":"pixel"}`, theirs.ID)},
		{"POST", fmt.Sprintf("/v1/segments/%d/upload", segment.ID), strings.Repeat("a", 32)},
		{"POST", "/v1/segments/upload", strings.Repeat("a", 32) + ",1"},
		{"POST", "/v1/system/kill-switch", `{"on":true}`},
	}
	adminOnly := func(path string) bool {
		return path == "/v1/advertisers" || path == "/v1/segments/upload" ||
			strings.HasSuffix(path, "/moderate") || strings.HasSuffix(path, "/kill-switch")
	}
	noKey := s.do("", "GET", campaignPath(own.ID), "", "")
	for _, r := range all {
		for name, key := range map[string]string{"none": "", "unknown": "dsp_unknown", "revoked": revoked} {
			got := s.do(key, r.method, r.path, `"1"`, r.body)
			if got.status != 401 || got.body != noKey.body || got.header.Get("WWW-Authenticate") != "Bearer" ||
				got.header.Get("Content-Type") != "application/problem+json" {
				t.Errorf("%s %s, key %s: %d %s", r.method, r.path, name, got.status, got.body)
			}
		}
		want := 404
		if adminOnly(r.path) {
			want = 403
		}
		// With and without If-Match: the object of others does not exist.
		for _, ifMatch := range []string{`"1"`, "", `"99"`} {
			if got := s.do(myKey, r.method, r.path, ifMatch, r.body); got.status != want {
				t.Errorf("%s %s of others, If-Match %q: %d %s", r.method, r.path, ifMatch, got.status, got.body)
			}
		}
	}
	// A missing object looks like a foreign one, to the administrator too.
	for _, path := range []string{"/v1/campaigns/999999", "/v1/campaigns/0", "/v1/campaigns/x", "/v1/campaigns/99999999999"} {
		for _, key := range []string{myKey, adminKey} {
			if got := s.do(key, "GET", path, "", ""); got.status != 404 || got.body != s.do(myKey, "GET", campaignPath(foreign.ID), "", "").body {
				t.Errorf("%s: %d %s", path, got.status, got.body)
			}
		}
	}
	if n := s.count("SELECT count(*) FROM outbox"); n != outbox {
		t.Errorf("refused requests wrote %d messages", n-outbox)
	}
	if n := s.count("SELECT count(*) FROM audit_log"); n != audit {
		t.Errorf("refused requests wrote %d records", n-audit)
	}

	// The owner reads its own.
	ok[api.Advertiser](s, 200, myKey, "GET", fmt.Sprintf("/v1/advertisers/%d", mine.ID), "", "")
	ok[api.Segment](s, 201, myKey, "POST", "/v1/segments", "",
		fmt.Sprintf(`{"advertiser_id":%d,"name":"s","source":"pixel"}`, mine.ID))
	for _, r := range []struct{ method, path string }{
		{"POST", fmt.Sprintf("/v1/advertisers/%d/topups", mine.ID)},
		{"GET", campaignPath(own.ID) + "/stats?from=2030-01-01&group=hour"},
	} {
		if got := s.do(myKey, r.method, r.path, "", ""); got.status != 501 {
			t.Errorf("%s %s: %d", r.method, r.path, got.status)
		}
	}
	if got := s.do(myKey, "GET", "/v1/nothing", "", ""); got.status != 404 || got.header.Get("Content-Type") != "application/problem+json" {
		t.Errorf("%d %s", got.status, got.body)
	}
	if got := s.do(myKey, "DELETE", campaignPath(own.ID), "", ""); got.status != 405 || got.header.Get("Allow") == "" {
		t.Errorf("%d %v", got.status, got.header)
	}
}

func TestIfMatch(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	creative := ok[catalog.Creative](s, 201, adminKey, "POST", campaignPath(c.ID)+"/creatives", tag(1), creativeJSON)
	before := s.count("SELECT count(*) FROM outbox")
	for _, r := range []struct{ method, path, body string }{
		{"PATCH", campaignPath(c.ID), `{"name":"x"}`},
		{"POST", campaignPath(c.ID) + "/pause", ""},
		{"POST", campaignPath(c.ID) + "/resume", ""},
		{"POST", campaignPath(c.ID) + "/creatives", creativeJSON},
		{"POST", fmt.Sprintf("/v1/creatives/%d/moderate", creative.ID), `{"status":"approved"}`},
	} {
		if got := s.do(adminKey, r.method, r.path, "", r.body); got.status != 428 {
			t.Errorf("%s %s without If-Match: %d %s", r.method, r.path, got.status, got.body)
		}
		for _, stale := range []string{`"1"`, `"3"`, `W/"2"`, "*", "x", `"2", "3"`} {
			if got := s.do(adminKey, r.method, r.path, stale, r.body); got.status != 412 {
				t.Errorf("%s %s with If-Match %s: %d %s", r.method, r.path, stale, got.status, got.body)
			}
		}
	}
	if n := s.count("SELECT count(*) FROM outbox"); n != before {
		t.Errorf("%d messages of refused changes", n-before)
	}
	if got := s.do(adminKey, "POST", "/v1/creatives/999/moderate", tag(1), `{"status":"approved"}`); got.status != 404 {
		t.Errorf("%d", got.status)
	}
}

func TestBadBodies(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	other := s.advertiser("UTC")
	foreignSegment := ok[api.Segment](s, 201, adminKey, "POST", "/v1/segments", "",
		fmt.Sprintf(`{"advertiser_id":%d,"name":"s","source":"upload"}`, other.ID))
	good := campaignJSON(adv.ID)
	with := func(old, new string) string {
		t.Helper()
		if !strings.Contains(good, old) {
			t.Fatalf("no %s", old)
		}
		return strings.Replace(good, old, new, 1)
	}
	extra := func(field string) string { return strings.Replace(good, "{", "{"+field+",", 1) }
	const budget = `"daily_budget_micros":5000000`
	for name, tt := range map[string]struct {
		body string
		want int
	}{
		"unknown field":     {extra(`"bid":1`), 400},
		"unknown targeting": {extra(`"targeting":{"cities":["x"]}`), 400},
		"another case":      {with(`"goal"`, `"Goal"`), 400},
		"repeated field":    {extra(`"goal":"cpm"`), 400},
		"status at create":  {extra(`"status":"active"`), 400},
		"version at create": {extra(`"version":7`), 400},
		"fraction":          {with(budget, `"daily_budget_micros":1.5`), 400},
		"exponent":          {with(budget, `"daily_budget_micros":1e3`), 400},
		"text":              {with(budget, `"daily_budget_micros":"5000000"`), 400},
		"beyond int64":      {with(budget, `"daily_budget_micros":9223372036854775808`), 400},
		"beyond the limit":  {with(budget, `"daily_budget_micros":1000000000000001`), 422},
		"no budget":         {with(","+budget, ``), 422},
		"null budget":       {with(budget, `"daily_budget_micros":null`), 422},
		"bad time":          {with(`2030-01-07T12:00:00Z`, `tomorrow`), 400},
		"not an object":     {`[]`, 400},
		"null":              {`null`, 400},
		"empty":             {``, 400},
		"not JSON":          {`{"name":`, 400},
		"two objects":       {good + good, 400},
		"too large":         {extra(`"name":"` + strings.Repeat("a", 5000) + `"`), 413},
		"unknown advertiser": {
			strings.Replace(good, fmt.Sprintf(`"advertiser_id":%d`, adv.ID), `"advertiser_id":999`, 1), 404,
		},
		"segment of others": {extra(fmt.Sprintf(`"targeting":{"segments_any":[%d]}`, foreignSegment.ID)), 422},
		"missing segment":   {extra(`"targeting":{"segments_none":[4294967295]}`), 422},
		"bad exchange":      {extra(`"targeting":{"exchange_ids":[3]}`), 422},
	} {
		if got := s.do(adminKey, "POST", "/v1/campaigns", "", tt.body); got.status != tt.want ||
			got.header.Get("Content-Type") != "application/problem+json" {
			t.Errorf("%s: %d %s", name, got.status, got.body)
		}
	}
	if n := s.count("SELECT count(*) FROM campaign"); n != 0 {
		t.Fatalf("%d campaigns saved", n)
	}

	c := s.campaign(adv.ID)
	for name, tt := range map[string]struct {
		body string
		want int
	}{
		"advertiser":        {`{"advertiser_id":2}`, 400},
		"unknown":           {`{"bid":1}`, 400},
		"unknown targeting": {`{"targeting":{"geo":[]}}`, 400},
		"fraction":          {`{"max_bid_micros":0.5}`, 400},
		"null name":         {`{"name":null}`, 422},
		"null money":        {`{"goal_price_micros":null}`, 422},
		"null start":        {`{"starts_at":null}`, 422},
		"one of freq":       {`{"freq_count":1}`, 422},
		"status active":     {`{"status":"active"}`, 422},
		"status null":       {`{"status":null}`, 422},
		"end before start":  {`{"ends_at":"2000-01-01T00:00:00Z"}`, 422},
		"segment of others": {fmt.Sprintf(`{"targeting":{"segments_none":[%d]}}`, foreignSegment.ID), 422},
	} {
		if got := s.do(adminKey, "PATCH", campaignPath(c.ID), tag(1), tt.body); got.status != tt.want {
			t.Errorf("patch %s: %d %s", name, got.status, got.body)
		}
	}
	if got := s.get(c.ID); got.Version != 1 {
		t.Errorf("version %d after refused changes", got.Version)
	}

	for name, tt := range map[string]struct{ path, body string }{
		"posixrules":       {"/v1/advertisers", `{"name":"a","timezone":"posixrules"}`},
		"Factory":          {"/v1/advertisers", `{"name":"a","timezone":"Factory"}`},
		"currency":         {"/v1/advertisers", `{"name":"a","currency":"USD"}`},
		"no name":          {"/v1/advertisers", `{}`},
		"source":           {"/v1/segments", fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"x"}`, adv.ID)},
		"ttl":              {"/v1/segments", fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"pixel","ttl_days":0}`, adv.ID)},
		"long ttl":         {"/v1/segments", fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"pixel","ttl_days":366}`, adv.ID)},
		"kill switch":      {"/v1/system/kill-switch", `{}`},
		"kill switch null": {"/v1/system/kill-switch", `{"on":null}`},
	} {
		if got := s.do(adminKey, "POST", tt.path, "", tt.body); got.status != 422 {
			t.Errorf("%s: %d %s", name, got.status, got.body)
		}
	}
	if got := s.do(adminKey, "POST", campaignPath(c.ID)+"/creatives", tag(1), `{"width":1}`); got.status != 422 {
		t.Errorf("creative: %d %s", got.status, got.body)
	}
	if n := s.count("SELECT count(*) FROM advertiser"); n != 2 {
		t.Errorf("%d advertisers", n)
	}
	if n := s.count("SELECT count(*) FROM segment"); n != 1 {
		t.Errorf("%d segments", n)
	}
	if n := s.count("SELECT count(*) FROM creative"); n != 0 {
		t.Errorf("%d creatives", n)
	}
}

func TestList(t *testing.T) {
	s := newStand(t) // pages of 3
	mine, theirs := s.advertiser("UTC"), s.advertiser("UTC")
	myKey, _ := s.key(mine.ID)
	var want []int32
	for range 4 {
		want = append(want, s.campaign(mine.ID).ID)
		s.campaign(theirs.ID)
	}

	walk := func(key, query string, between func()) (got []int32) {
		t.Helper()
		cursor := ""
		for range 20 {
			page := ok[api.CampaignList](s, 200, key, "GET", "/v1/campaigns?"+query+"&cursor="+cursor, "", "")
			if len(page.Items) > 3 {
				t.Fatalf("%d items in a page", len(page.Items))
			}
			for _, c := range page.Items {
				got = append(got, c.ID)
			}
			if page.NextCursor == "" {
				return got
			}
			cursor = page.NextCursor
			between()
		}
		t.Fatal("no last page")
		return nil
	}
	// Campaigns made between the pages: nothing repeats and nothing old is lost.
	added := 0
	got := walk(myKey, "", func() {
		if added < 3 {
			added++
			want = append(want, s.campaign(mine.ID).ID)
			s.campaign(theirs.ID)
		}
	})
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	// The same cursor gives the same page: two full pages and more after them.
	for range 3 {
		s.campaign(mine.ID)
	}
	first := s.do(myKey, "GET", "/v1/campaigns", "", "")
	cursor := ok[api.CampaignList](s, 200, myKey, "GET", "/v1/campaigns", "", "").NextCursor
	second := s.do(myKey, "GET", "/v1/campaigns?cursor="+cursor, "", "")
	s.campaign(mine.ID)
	if s.do(myKey, "GET", "/v1/campaigns", "", "").body != first.body ||
		s.do(myKey, "GET", "/v1/campaigns?cursor="+cursor, "", "").body != second.body {
		t.Error("a page changed with an insert after it")
	}

	if all := walk(adminKey, "", func() {}); len(all) != s.count("SELECT count(*) FROM campaign") {
		t.Errorf("the administrator sees %d", len(all))
	}
	ok[catalog.Campaign](s, 200, myKey, "POST", campaignPath(want[1])+"/pause", tag(1), "")
	if got := walk(adminKey, fmt.Sprintf("advertiser_id=%d&status=paused", mine.ID), func() {}); !slices.Equal(got, want[1:2]) {
		t.Errorf("paused: %v", got)
	}
	if got := walk(adminKey, "advertiser_id=999", func() {}); len(got) != 0 {
		t.Errorf("of nobody: %v", got)
	}
	for _, query := range []string{"status=x", "status=", "cursor=x", "cursor=-1", "advertiser_id=x", "limit=5", "status=draft&status=paused", "%zz"} {
		if r := s.do(myKey, "GET", "/v1/campaigns?"+query, "", ""); r.status != 400 {
			t.Errorf("%s: %d %s", query, r.status, r.body)
		}
	}
	empty := s.do(adminKey, "GET", "/v1/campaigns?status=archived", "", "")
	if empty.body != `{"items":[]}` {
		t.Errorf("%s", empty.body)
	}
}

// Of changes made at once with one version exactly one passes, and the messages
// of a campaign follow its versions.
func TestConcurrentChanges(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	creative := ok[catalog.Creative](s, 201, adminKey, "POST", campaignPath(c.ID)+"/creatives", tag(1), creativeJSON)
	version := int64(2)
	for round := range 10 {
		changes := []struct{ method, path, body string }{
			{"PATCH", campaignPath(c.ID), fmt.Sprintf(`{"name":"a%d"}`, round)},
			{"PATCH", campaignPath(c.ID), fmt.Sprintf(`{"name":"b%d"}`, round)},
			{"PATCH", campaignPath(c.ID), fmt.Sprintf(`{"max_bid_micros":%d}`, 100+round)},
			{"POST", campaignPath(c.ID) + "/creatives", creativeJSON},
			{"PATCH", campaignPath(c.ID), fmt.Sprintf(`{"daily_budget_micros":%d}`, 100+round)},
		}
		if round == 0 {
			changes = append(changes, struct{ method, path, body string }{
				"POST", fmt.Sprintf("/v1/creatives/%d/moderate", creative.ID), `{"status":"approved"}`,
			})
		}
		start := make(chan struct{})
		statuses := make([]int, len(changes))
		var wg sync.WaitGroup
		for i, ch := range changes {
			wg.Go(func() {
				<-start
				statuses[i] = s.do(adminKey, ch.method, ch.path, tag(version), ch.body).status
			})
		}
		close(start)
		wg.Wait()
		passed := 0
		for _, status := range statuses {
			switch status {
			case 200, 201:
				passed++
			case 412:
			default:
				t.Fatalf("round %d: %v", round, statuses)
			}
		}
		if passed != 1 {
			t.Fatalf("round %d: %d changes passed: %v", round, passed, statuses)
		}
		version++
		if got := s.checkOutbox(c.ID); got.Version != uint64(version) {
			t.Fatalf("round %d: version %d, want %d", round, got.Version, version)
		}
	}
}

// A change made at once with another one of the same version does not undo it:
// the loser gets 412, repeats its change and both are there.
func TestNoLostUpdate(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	version := c.Version
	for round := range 15 {
		c = ok[catalog.Campaign](s, 200, adminKey, "POST", campaignPath(c.ID)+"/resume", tag(version), "")
		budget, name := int64(1000+round), fmt.Sprintf("name %d", round)
		changes := []struct {
			method, path, body string
			done               func(catalog.Campaign) bool
		}{
			{"PATCH", campaignPath(c.ID), fmt.Sprintf(`{"daily_budget_micros":%d}`, budget),
				func(c catalog.Campaign) bool { return c.DailyBudgetMicros == budget }},
			{"PATCH", campaignPath(c.ID), fmt.Sprintf(`{"name":%q}`, name),
				func(c catalog.Campaign) bool { return c.Name == name }},
			{"POST", campaignPath(c.ID) + "/pause", "",
				func(c catalog.Campaign) bool { return c.Status == "paused" }},
		}
		start := make(chan struct{})
		statuses := make([]int, len(changes))
		var wg sync.WaitGroup
		for i, ch := range changes {
			wg.Go(func() {
				<-start
				statuses[i] = s.do(adminKey, ch.method, ch.path, tag(c.Version), ch.body).status
			})
		}
		close(start)
		wg.Wait()
		now := s.get(c.ID)
		if now.Version != c.Version+1 {
			t.Fatalf("round %d: version %d after %d: %v", round, now.Version, c.Version, statuses)
		}
		for i, ch := range changes {
			if ch.done(now) != (statuses[i] == 200) || (statuses[i] != 200 && statuses[i] != 412) {
				t.Fatalf("round %d: statuses %v, campaign %+v", round, statuses, now)
			}
		}
		for i, ch := range changes {
			if statuses[i] == 412 {
				now = ok[catalog.Campaign](s, 200, adminKey, ch.method, ch.path, tag(now.Version), ch.body)
			}
		}
		for i, ch := range changes {
			if !ch.done(now) {
				t.Fatalf("round %d: change %d is undone: %+v", round, i, now)
			}
		}
		version = now.Version
	}
	s.checkOutbox(c.ID)
	// Each record of the audit starts from where the one before it ended.
	if n := s.count(`SELECT count(*) FROM (SELECT before, lag(after) OVER (PARTITION BY entity_id ORDER BY id) AS earlier
FROM audit_log WHERE entity = 'campaign') x WHERE before IS DISTINCT FROM earlier`); n != 0 {
		t.Errorf("%d records of audit_log do not follow the earlier ones", n)
	}
}

// The second guard behind the lock.
func TestUpdateOfAnEarlierVersion(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	ok[catalog.Campaign](s, 200, adminKey, "PATCH", campaignPath(c.ID), tag(1), `{"name":"newer"}`)
	c.Name = "older"
	err := pgx.BeginFunc(t.Context(), s.pool, func(tx pgx.Tx) error { return catalog.Update(t.Context(), tx, &c) })
	if !errors.Is(err, catalog.ErrStale) || s.get(c.ID).Name != "newer" {
		t.Errorf("got %v", err)
	}
}

func TestCreativeLimit(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	if _, err := s.pool.Exec(t.Context(), `INSERT INTO creative (campaign_id, width, height, image_url, landing_url, adomain)
SELECT $1, 1, 1, 'https://a.example', 'https://a.example', 'a.example' FROM generate_series(1, 99)`, c.ID); err != nil {
		t.Fatal(err)
	}
	ok[catalog.Creative](s, 201, adminKey, "POST", campaignPath(c.ID)+"/creatives", tag(1), creativeJSON)
	if got := s.do(adminKey, "POST", campaignPath(c.ID)+"/creatives", tag(2), creativeJSON); got.status != 422 {
		t.Errorf("the 101st creative: %d %s", got.status, got.body)
	}
	if n := s.count("SELECT count(*) FROM creative"); n != 100 || s.get(c.ID).Version != 2 {
		t.Errorf("%d creatives", n)
	}
}

func TestNullAndCurrency(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	c := s.campaign(adv.ID)
	advertisers := s.count("SELECT count(*) FROM advertiser")
	create := func(field string) string { return strings.Replace(campaignJSON(adv.ID), "{", "{"+field+",", 1) }
	creative := func(field string) string { return strings.Replace(creativeJSON, "{", "{"+field+",", 1) }
	segment := fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"pixel","ttl_days":null}`, adv.ID)
	campaigns, creatives := "/v1/campaigns", campaignPath(c.ID)+"/creatives"
	for _, tt := range []struct{ method, path, body string }{
		{"POST", campaigns, create(`"pacing":null`)},
		{"POST", campaigns, create(`"targeting":null`)},
		{"POST", campaigns, create(`"targeting":{"regions":null}`)},
		{"POST", campaigns, create(`"targeting":{"regions":[null]}`)},
		{"POST", campaigns, create(`"targeting":{"hours":[1,null]}`)},
		{"POST", campaigns, create(`"targeting":{"device_types":[null]}`)},
		{"POST", campaigns, create(`"targeting":{"segments_any":[null]}`)},
		{"PATCH", campaignPath(c.ID), `{"pacing":null}`},
		{"PATCH", campaignPath(c.ID), `{"targeting":null}`},
		{"PATCH", campaignPath(c.ID), `{"targeting":{"hours":[null]}}`},
		{"POST", creatives, creative(`"erid":null`)},
		{"POST", creatives, creative(`"iab_categories":null`)},
		{"POST", creatives, creative(`"iab_categories":[null]`)},
		{"POST", "/v1/segments", segment},
		{"POST", "/v1/advertisers", `{"name":"a","timezone":null}`},
		{"POST", "/v1/advertisers", `{"name":"a","currency":null}`},
		{"POST", "/v1/advertisers", `{"name":"a","currency":"RUBLES"}`},
		{"POST", "/v1/advertisers", `{"name":"a","currency":"RUB "}`},
		{"POST", "/v1/advertisers", `{"name":"a","currency":"rub"}`},
		{"POST", "/v1/advertisers", `{"name":"a","currency":"USD"}`},
	} {
		if got := s.do(adminKey, tt.method, tt.path, tag(1), tt.body); got.status != 422 {
			t.Errorf("%s %s %s: %d %s", tt.method, tt.path, tt.body, got.status, got.body)
		}
	}
	if s.count("SELECT count(*) FROM campaign") != 1 || s.get(c.ID).Version != 1 ||
		s.count("SELECT count(*) FROM advertiser") != advertisers || s.count("SELECT count(*) FROM segment") != 0 {
		t.Error("a refused request has written something")
	}
	ok[api.Advertiser](s, 201, adminKey, "POST", "/v1/advertisers", "", `{"name":"a","currency":"RUB"}`)
}

// A campaign that the checks no longer pass, here of an exchange that was
// removed and with a price saved before its limit, can still be stopped.
func TestStopOfACampaignThatNoLongerPasses(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	ok[catalog.Campaign](s, 200, adminKey, "POST", campaignPath(c.ID)+"/resume", tag(1), "")
	s.exec(`UPDATE campaign SET targeting = '{"exchange_ids":[7]}', max_bid_micros = 2000000000000000`)
	path := campaignPath(c.ID)
	for _, body := range []string{`{"name":"x"}`, `{"status":"archived","name":"x"}`} {
		if got := s.do(adminKey, "PATCH", path, tag(2), body); got.status != 422 {
			t.Errorf("%s: %d %s", body, got.status, got.body)
		}
	}
	ok[catalog.Campaign](s, 200, adminKey, "POST", path+"/pause", tag(2), "")
	got := ok[catalog.Campaign](s, 200, adminKey, "PATCH", path, tag(3), `{"status":"archived"}`)
	messages := s.messages(fmt.Sprintf("c%d", c.ID))
	if last := messages[len(messages)-1].GetUpsert(); got.Status != "archived" || last.GetActive() ||
		last.GetVersion() != 4 || got.MaxBidMicros != 2000000000000000 {
		t.Errorf("%+v %v", got, last)
	}
}

// A damaged row and a fault of the file storage are not "try again later". Each
// has a stand of its own: the log takes one such line a second.
func TestFaultsThatAreNotUnavailability(t *testing.T) {
	t.Run("damaged row", func(t *testing.T) {
		s := newStand(t)
		c := s.campaign(s.advertiser("UTC").ID)
		s.exec(`UPDATE campaign SET targeting = '{"hours":"x"}'`)
		if got := s.do(adminKey, "GET", campaignPath(c.ID), "", ""); got.status != 500 {
			t.Errorf("%d %s", got.status, got.body)
		}
		const cause = `read campaigns: targeting of a campaign: wrong JSON at \"/hours\"`
		if !strings.Contains(s.logs.String(), cause) {
			t.Errorf("no %q in the log: %s", cause, s.logs.String())
		}
	})
	t.Run("file storage", func(t *testing.T) {
		s := newStand(t)
		// The name of the next list is taken by a folder: the rename fails.
		if err := os.MkdirAll(s.filesDir+"/uploads/segments/1.txt/x", 0o755); err != nil {
			t.Fatal(err)
		}
		if got := s.do(adminKey, "POST", "/v1/segments/upload", "", strings.Repeat("a", 32)+",1"); got.status != 500 {
			t.Errorf("%d %s", got.status, got.body)
		}
		if !strings.Contains(s.logs.String(), "files: rename") {
			t.Errorf("the log: %s", s.logs.String())
		}
	})
}

// An empty string in a PATCH is a wrong value, not "take the default".
func TestEmptyStringInPatch(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	c := ok[catalog.Campaign](s, 201, adminKey, "POST", "/v1/campaigns", "",
		strings.Replace(campaignJSON(adv.ID), "{", `{"pacing":"asap",`, 1))
	for _, body := range []string{
		`{"pacing":""}`, `{"pacing":"","status":"archived"}`, `{"name":""}`, `{"goal":""}`, `{"status":""}`,
		`{"targeting":{"domains_deny":[""]}}`, `{"targeting":{"os":[""]}}`,
	} {
		if got := s.do(adminKey, "PATCH", campaignPath(c.ID), tag(1), body); got.status != 422 {
			t.Errorf("%s: %d %s", body, got.status, got.body)
		}
	}
	if got := s.get(c.ID); got.Pacing != "asap" || got.Version != 1 || got.Status != "draft" {
		t.Errorf("%+v", got)
	}
}

// A failure after any of the writes, or at the commit, leaves none of them.
func TestAtomicity(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	c := s.campaign(adv.ID)
	creative := ok[catalog.Creative](s, 201, adminKey, "POST", campaignPath(c.ID)+"/creatives", tag(1), creativeJSON)
	s.exec(`CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'boom'; END $$`)

	const state = `SELECT md5(concat(
(SELECT string_agg(x::text, ',' ORDER BY x.id) FROM campaign x),
(SELECT string_agg(x::text, ',' ORDER BY x.id) FROM creative x),
(SELECT string_agg(x::text, ',' ORDER BY x.id) FROM segment x),
(SELECT string_agg(x::text, ',' ORDER BY x.id) FROM segment_upload x),
(SELECT string_agg(x::text, ',' ORDER BY x.id) FROM advertiser x),
(SELECT string_agg(x::text, ',') FROM kill_switch x),
(SELECT count(*) FROM audit_log), (SELECT count(*) FROM outbox)))`
	snapshot := func() (v string) {
		t.Helper()
		if err := s.pool.QueryRow(t.Context(), state).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	changes := map[string]struct {
		table, ifMatch, method, path, body string
	}{
		"create":   {"campaign", "", "POST", "/v1/campaigns", campaignJSON(adv.ID)},
		"patch":    {"campaign", tag(2), "PATCH", campaignPath(c.ID), `{"name":"x"}`},
		"pause":    {"campaign", tag(2), "POST", campaignPath(c.ID) + "/pause", ""},
		"creative": {"creative", tag(2), "POST", campaignPath(c.ID) + "/creatives", creativeJSON},
		"moderate": {"creative", tag(2), "POST", fmt.Sprintf("/v1/creatives/%d/moderate", creative.ID), `{"status":"approved"}`},
		"segment":  {"segment", "", "POST", "/v1/segments", fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"pixel"}`, adv.ID)},
		"upload":   {"segment_upload", "", "POST", "/v1/segments/upload", strings.Repeat("a", 32) + ",1"},
		"switch":   {"kill_switch", "", "POST", "/v1/system/kill-switch", `{"on":true}`},
		"client":   {"advertiser", "", "POST", "/v1/advertisers", `{"name":"b"}`},
	}
	for name, ch := range changes {
		faults := map[string]string{
			"object": "AFTER INSERT OR UPDATE ON " + ch.table + " FOR EACH ROW",
			"audit":  "AFTER INSERT ON audit_log FOR EACH ROW",
			"outbox": "AFTER INSERT ON outbox FOR EACH ROW",
			"commit": "", // fails when everything is written
		}
		if ch.table == "advertiser" {
			delete(faults, "outbox") // no message is about an advertiser alone
			delete(faults, "commit")
		}
		for fault, when := range faults {
			trigger := "CREATE TRIGGER boom " + when + " EXECUTE FUNCTION boom()"
			table := strings.Fields(strings.SplitAfter(when+" ON outbox", " ON ")[1])[0]
			if fault == "commit" {
				table = "outbox"
				trigger = "CREATE CONSTRAINT TRIGGER boom AFTER INSERT ON outbox DEFERRABLE INITIALLY DEFERRED " +
					"FOR EACH ROW EXECUTE FUNCTION boom()"
			}
			s.exec(trigger)
			before := snapshot()
			if got := s.do(adminKey, ch.method, ch.path, ch.ifMatch, ch.body); got.status != 500 {
				t.Errorf("%s, fault at %s: %d %s", name, fault, got.status, got.body)
			}
			if snapshot() != before {
				t.Errorf("%s, fault at %s: something was left", name, fault)
			}
			s.exec("DROP TRIGGER boom ON " + table)
		}
	}
}

func TestKillSwitchAndSegments(t *testing.T) {
	s := newStand(t)
	for i, on := range []bool{true, true, false} {
		got := ok[api.KillSwitch](s, 200, adminKey, "POST", "/v1/system/kill-switch", "", fmt.Sprintf(`{"on":%v}`, on))
		if got.On != on || got.Version != int64(i+1) {
			t.Fatalf("%+v", got)
		}
	}
	messages := s.messages("ks")
	for i, m := range messages {
		if k := m.GetKillSwitch(); k.GetVersion() != uint64(i+1) || k.GetOn() != (i < 2) {
			t.Errorf("message %d: %v", i, k)
		}
	}
	if len(messages) != 3 || s.count("SELECT count(*) FROM kill_switch WHERE NOT engaged AND version = 3") != 1 {
		t.Error("state of the kill switch")
	}

	adv := s.advertiser("UTC")
	body := fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"upload","ttl_days":365}`, adv.ID)
	seg := ok[api.Segment](s, 201, adminKey, "POST", "/v1/segments", "", body)
	m := s.messages(fmt.Sprintf("s%d", seg.ID))
	if len(m) != 1 || m[0].GetSegment().GetTtlDays() != 365 || m[0].GetSegment().GetAdvertiserId() != uint32(adv.ID) ||
		m[0].GetSegment().GetVersion() != 1 {
		t.Errorf("%v", m)
	}
	if got := s.do(adminKey, "POST", "/v1/segments", "", body); got.status != 409 {
		t.Errorf("same name: %d %s", got.status, got.body)
	}
	if got := ok[api.Segment](s, 201, adminKey, "POST", "/v1/segments", "",
		fmt.Sprintf(`{"advertiser_id":%d,"name":"m","source":"pixel"}`, adv.ID)); got.TTLDays != 90 {
		t.Errorf("%+v", got)
	}
	// A campaign may name a segment of its advertiser.
	ok[catalog.Campaign](s, 201, adminKey, "POST", "/v1/campaigns", "",
		strings.Replace(campaignJSON(adv.ID), "{", fmt.Sprintf(`{"targeting":{"segments_any":[%d,%d]},`, seg.ID, seg.ID), 1))
}

func TestUpload(t *testing.T) {
	s := newStand(t, func(o *api.Options) { o.MaxUploadBytes = 100 << 10 })
	adv := s.advertiser("UTC")
	owner, _ := s.key(adv.ID)
	seg := ok[api.Segment](s, 201, owner, "POST", "/v1/segments", "",
		fmt.Sprintf(`{"advertiser_id":%d,"name":"n","source":"upload"}`, adv.ID))
	path := fmt.Sprintf("/v1/segments/%d/upload", seg.ID)
	user := strings.Repeat("a", 32)

	// Longer than the body of a JSON request may be.
	list := strings.Repeat(user+"\n", 1000)
	one := ok[api.Upload](s, 201, owner, "POST", path, "", list)
	many := ok[api.Upload](s, 201, adminKey, "POST", "/v1/segments/upload", "", user+",1,2\n")
	for _, tt := range []struct {
		up      api.Upload
		segment int32
		text    string
	}{{one, seg.ID, list}, {many, 0, user + ",1,2\n"}} {
		if tt.up.SegmentID != tt.segment || tt.up.Path != fmt.Sprintf("uploads/segments/%d.txt", tt.up.ID) {
			t.Fatalf("%+v", tt.up)
		}
		if s.read(tt.up.Path) != tt.text {
			t.Errorf("the file of %d differs", tt.up.ID)
		}
		m := s.messages(fmt.Sprintf("u%d", tt.up.ID))
		if len(m) != 1 || m[0].GetSegmentUpload().GetPath() != tt.up.Path ||
			m[0].GetSegmentUpload().GetSegmentId() != uint32(tt.segment) || m[0].GetSegmentUpload().GetId() != uint64(tt.up.ID) {
			t.Errorf("%v", m)
		}
		if s.count("SELECT count(*) FROM segment_upload WHERE id = $1 AND path = $2 AND coalesce(segment_id, 0) = $3",
			tt.up.ID, tt.up.Path, tt.segment) != 1 {
			t.Errorf("no record of %d", tt.up.ID)
		}
	}

	files := s.fileList()
	records := s.count("SELECT count(*) FROM segment_upload")
	for name, tt := range map[string]struct {
		key, path, body string
		want            int
	}{
		"bad last line": {owner, path, list + "x\n", 422},
		"empty":         {owner, path, "", 422},
		"own segments":  {owner, path, user + ",1\n", 422},
		"none in many":  {adminKey, "/v1/segments/upload", user + "\n", 422},
		"too large":     {owner, path, strings.Repeat(user+"\n", 4000), 413},
		"no segment":    {adminKey, "/v1/segments/999/upload", user, 404},
	} {
		if got := s.do(tt.key, "POST", tt.path, "", tt.body); got.status != tt.want {
			t.Errorf("%s: %d %s", name, got.status, got.body)
		}
	}
	// A client that goes away in the middle of its list.
	body, writer := io.Pipe()
	u := newUpload(t, s, path, owner, body)
	if _, err := io.WriteString(writer, user+"\n"); err != nil {
		t.Fatal(err)
	}
	wait(t, "temporary file", func() bool { return len(s.fileList()) == len(files)+1 })
	u.abort(writer)
	wait(t, "removal of the temporary file", func() bool { return slices.Equal(s.fileList(), files) })

	if n := s.count("SELECT count(*) FROM segment_upload"); n != records {
		t.Errorf("%d records left", n-records)
	}

	without := newStand(t, func(o *api.Options) { o.Files = nil })
	if got := without.do(adminKey, "POST", "/v1/segments/upload", "", user+",1"); got.status != 503 {
		t.Errorf("no storage: %d", got.status)
	}
}

// No key, hash, body or value reaches the log, whatever fails.
func TestNothingSecretInTheLog(t *testing.T) {
	s := newStand(t)
	adv := s.advertiser("UTC")
	owner, _ := s.key(adv.ID)
	const marker = "marker-of-a-body-42"
	s.exec(`CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS
$$ BEGIN RAISE EXCEPTION 'quotes %', NEW.after; END $$`)
	s.exec("CREATE TRIGGER boom AFTER INSERT ON audit_log FOR EACH ROW EXECUTE FUNCTION boom()")
	body := strings.Replace(campaignJSON(adv.ID), `"name":"c"`, `"name":"`+marker+`"`, 1)
	if got := s.do(owner, "POST", "/v1/campaigns", "", body); got.status != 500 || strings.Contains(got.body, marker) {
		t.Fatalf("%d %s", got.status, got.body)
	}
	s.do(owner+marker, "POST", "/v1/campaigns", "", body)
	s.do(owner, "POST", "/v1/campaigns", "", `{"`+marker+`":1}`)
	s.pool.Close() // every query fails now
	if got := s.do(owner, "GET", "/v1/campaigns/1", "", ""); got.status != 503 {
		t.Fatalf("%d", got.status)
	}
	log := s.logs.String()
	if !strings.Contains(log, "request failed") || !strings.Contains(log, "POST /v1/campaigns") ||
		!strings.Contains(log, "postgres P0001") {
		t.Fatalf("the failures are not logged: %s", log)
	}
	for _, secret := range []string{marker, owner, adminKey, hex.EncodeToString(keys.Hash(owner)), hex.EncodeToString(keys.Hash(adminKey))} {
		if strings.Contains(log, secret) {
			t.Errorf("the log holds %q:\n%s", secret, log)
		}
	}
}

func TestMetrics(t *testing.T) {
	s := newStand(t)
	c := s.campaign(s.advertiser("UTC").ID)
	s.get(c.ID)
	s.do(adminKey, "GET", campaignPath(987654), "", "")
	s.do(adminKey, "GET", "/v1/secret/987654", "", "")
	families, err := s.metrics.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			data, err := json.Marshal(labels(m))
			if err != nil || strings.Contains(string(data), "987654") {
				t.Errorf("labels %s %v", data, err)
			}
			if f.GetName() == "control_http_requests_total" {
				l := labels(m)
				got[l["route"]+" "+l["code"]] = m.GetCounter().GetValue()
			}
		}
	}
	for _, key := range []string{"GET /v1/campaigns/{id} 200", "GET /v1/campaigns/{id} 404", "POST /v1/campaigns 201", "other 404"} {
		if got[key] != 1 {
			t.Errorf("%s: %v in %v", key, got[key], got)
		}
	}
}

func labels(m *dto.Metric) map[string]string {
	out := map[string]string{}
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}
