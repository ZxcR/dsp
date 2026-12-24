package httpapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
)

// worstCampaigns are 50 000 campaigns of which `matching` accept a 300x250
// request, about 290 in TZ 6.1. Each of those has two creatives that the last
// entry of bcat or badv of worstBodies blocks, so that the whole lists are
// walked for both.
func worstCampaigns(matching int) []*dspv1.Campaign {
	out := make([]*dspv1.Campaign, 50_000)
	for i := range out {
		c := campaign(uint32(i + 1))
		if i%(len(out)/matching) != 0 {
			c.Creatives[0].Width, c.Creatives[0].Height = 728, 90
			c.Targeting.IabCategories = []string{"IAB1", fmt.Sprint("IAB", i%300)}
		} else {
			// lab seed gives a tenth such a list; all of them is the worst.
			c.Targeting.DomainsDeny = []string{"denied.example"}
			c.Creatives[0].IabCategories = []string{"IAB3-1", "IAB25-3"}
			second := proto.CloneOf(c.Creatives[0])
			second.Id++
			c.Creatives = append(c.Creatives, second)
		}
		out[i] = c
	}
	return out
}

// repeat fills a list up to the size with one entry and ends it with last.
func repeat(head, entry, last, tail string) string {
	n := (MaxBodyBytes - len(head) - len(last) - len(tail)) / (len(entry) + 1)
	return head + strings.Repeat(entry+",", n) + last + tail
}

// numbered fills a list up to size bytes with entries that differ, the latest
// first: nothing to drop as a repeat and the most to sort.
func numbered(size int, entry func(i int) string) string {
	var list []string
	for i, n := 0, 0; ; i++ {
		e := entry(i)
		if n += len(e) + 1; n > size {
			break
		}
		list = append(list, e)
	}
	slices.Reverse(list)
	return strings.Join(list, ",")
}

// worstBodies are bodies at the limit, each long in one place or in several,
// with the four impressions that max_imps allows.
func worstBodies() map[string]string {
	const imp = `{"id":"%d","banner":{"w":300,"h":250}}`
	four := func(f string) string {
		return fmt.Sprintf(f, 1) + "," + fmt.Sprintf(f, 2) + "," + fmt.Sprintf(f, 3) + "," + fmt.Sprintf(f, 4)
	}
	imps := four(imp)
	head := `{"id":"r","imp":[` + imps + `],`
	distinct := func(i int) string { return `"d` + strconv.FormatInt(int64(i), 36) + `"` }
	// Sizes that differ, the usual one among them, for each impression.
	formats := numbered(MaxBodyBytes/4-100, func(i int) string {
		return fmt.Sprintf(`{"w":%d,"h":250}`, 300+i)
	})
	const part = MaxBodyBytes/3 - 150
	return map[string]string{
		"ordinary": head + `"bcat":["IAB26"],"badv":["blocked.example"]}`,
		"badv":     repeat(head+`"badv":[`, `""`, `"shop.example"`, `]}`),
		"badv of near names": repeat(head+`"badv":[`, `"shop.examplf"`, `"shop.example"`,
			`]}`),
		"badv distinct": head + `"badv":[` + numbered(MaxBodyBytes-400, distinct) + `,"shop.example"]}`,
		"badv capitals": repeat(head+`"badv":[`, `"A"`, `"SHOP.EXAMPLE"`, `]}`),
		"bcat":          repeat(head+`"bcat":[`, `""`, `"IAB3"`, `]}`),
		"bcat distinct": head + `"bcat":[` + numbered(MaxBodyBytes-400, distinct) + `,"IAB3"]}`,
		"long domain":   head + `"site":{"domain":"` + strings.Repeat("d", MaxBodyBytes-400) + `"}}`,
		"cat":           repeat(head+`"site":{"cat":[`, `"IAB1"`, `"IAB2"`, `]}}`),
		"sizes":         `{"id":"r","imp":[` + four(`{"id":"%d","banner":{"format":[`+formats+`]}}`) + `]}`,
		"imps":          repeat(`{"id":"r","imp":[`+imps+`,`, `{"id":"9"}`, `{"id":"9"}`, `]}`),
		"everything": head + `"badv":[` + numbered(part, distinct) + `,"shop.example"],"bcat":[` +
			numbered(part, distinct) + `,"IAB3"],"site":{"cat":[` + numbered(part, func(int) string { return `"IAB1"` }) + `]}}`,
	}
}

// Every worst body is within the limit and goes the whole way. How long it
// takes is for BenchmarkWorstBody: a time limit would depend on the machine.
func TestWorstBody(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Engine = newEngine(t, worstCampaigns(290), o.Now) })
	blocked := []string{"badv", "badv of near names", "badv distinct", "badv capitals", "bcat", "bcat distinct", "everything"}
	for name, body := range worstBodies() {
		if len(body) > MaxBodyBytes || (name != "ordinary" && len(body) < MaxBodyBytes*9/10) {
			t.Error(name, "has", len(body), "bytes")
		}
		want := http.StatusOK
		if slices.Contains(blocked, name) {
			want = http.StatusNoContent
		}
		if w := h.post("lab-main", body); w.Code != want {
			t.Error(name, w.Code)
		}
	}
}

// Run with: go test -run - -bench WorstBody -benchtime 100x
func BenchmarkWorstBody(b *testing.B) {
	for _, matching := range []int{290, 2000} {
		h := newHarness(b, func(o *Options) { o.Engine = newEngine(b, worstCampaigns(matching), o.Now) })
		for name, body := range worstBodies() {
			b.Run(fmt.Sprintf("matching=%d/%s", matching, name), func(b *testing.B) {
				for b.Loop() {
					w := httptest.NewRecorder()
					h.handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, Path+"lab-main", strings.NewReader(body)))
				}
			})
		}
	}
}
