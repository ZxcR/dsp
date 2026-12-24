package engine

import (
	"encoding/json"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/services/bidder/internal/openrtb"
)

// blockedByScan is the walk through the lists as they came, which the search
// replaced: the answers must be the same.
func blockedByScan(bcat, badv []string, cr *dspv1.Creative) bool {
	for _, domain := range badv {
		if strings.EqualFold(domain, cr.GetAdomain()) {
			return true
		}
	}
	for _, banned := range bcat {
		for _, category := range cr.GetIabCategories() {
			if rest, ok := strings.CutPrefix(category, banned); ok && (rest == "" || rest[0] == '-') {
				return true
			}
		}
	}
	return false
}

func TestSearchAgreesWithScan(t *testing.T) {
	rnd := rand.New(rand.NewPCG(3, 4))
	// A few pieces make collisions, prefixes and repeats frequent.
	word := func(pieces []string, least int) string {
		var s strings.Builder
		for range least + rnd.IntN(4) {
			s.WriteString(pieces[rnd.IntN(len(pieces))])
		}
		return s.String()
	}
	categories := []string{"IAB", "1", "2", "-", "a"}
	domains := []string{"a", "A", "k", "\u212a", "s", "\u017f", ".x", "Ё", "ё"}
	list := func(pieces []string) []string {
		// Short lists are walked and long ones searched: both.
		out := make([]string, rnd.IntN(3*shortList))
		for i := range out {
			out[i] = word(pieces, 0)
		}
		return out
	}
	found := map[bool]int{}
	for range 50_000 {
		bcat, badv := list(categories), list(domains)
		imp := map[string]any{"id": "1", "banner": map[string]any{"format": []map[string]int{
			{"w": 3, "h": 1}, {"w": 1, "h": 2}, {"w": 1, "h": 1 + rnd.IntN(3)}, {"w": 2, "h": 1},
		}}}
		body, err := json.Marshal(map[string]any{"id": "r", "imp": []any{imp}, "bcat": bcat, "badv": badv})
		if err != nil {
			t.Fatal(err)
		}
		r, err := openrtb.Parse(body, openrtb.Exchange{Number: 1, Currency: "RUB", DefaultAuctionType: openrtb.FirstPrice}, 4)
		if err != nil {
			t.Fatal(err)
		}
		// An empty entry of badv is dropped, so a creative has a domain here.
		cr := &dspv1.Creative{Adomain: word(domains, 1), IabCategories: []string{word(categories, 0), word(categories, 0)}}
		got, want := blocked(r, cr), blockedByScan(bcat, badv, cr)
		if got != want {
			t.Fatalf("bcat %q, badv %q, adomain %q, categories %q: %v, want %v", bcat, badv, cr.Adomain, cr.IabCategories, got, want)
		}
		found[got]++

		size := openrtb.Size{W: uint32(1 + rnd.IntN(3)), H: uint32(1 + rnd.IntN(3))}
		if got, want := accepts(&r.Imps[0], size), slices.Contains(r.Imps[0].Sizes, size); got != want {
			t.Fatal(r.Imps[0].Sizes, size, got)
		}
	}
	if found[true] < 1000 || found[false] < 1000 {
		t.Fatal("the data does not tell the two apart:", found)
	}
}
