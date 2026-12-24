package openrtb

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"unicode"
)

func TestParseMakesSetsOfTheForbidden(t *testing.T) {
	r, err := Parse([]byte(withImp(banner)[:len(withImp(banner))-1]+
		`,"bcat":["IAB26","IAB25","IAB26","iab25",""],"badv":["b.example","","A.Example","B.EXAMPLE","ПРИМЕР.РФ"]}`), exchange, 4)
	if err != nil {
		t.Fatal(err)
	}
	// Categories keep their case and the empty one: they mean what they meant.
	if want := []string{"", "IAB25", "IAB26", "iab25"}; !slices.Equal(r.BlockedCategories, want) {
		t.Errorf("bcat %q", r.BlockedCategories)
	}
	if want := []string{"a.example", "b.example", "пример.рф"}; !slices.Equal(r.BlockedDomains, want) {
		t.Errorf("badv %q", r.BlockedDomains)
	}
}

// Equal forms mean equal under strings.EqualFold, and the reverse: checked for
// every rune and on random names.
func TestFoldDomainAgreesWithEqualFold(t *testing.T) {
	for r := range unicode.MaxRune + 1 {
		if r >= 0xD800 && r <= 0xDFFF {
			continue // not a rune of a string
		}
		folded := FoldDomain(string(r))
		if !strings.EqualFold(folded, string(r)) {
			t.Fatalf("%U folds to %q", r, folded)
		}
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if FoldDomain(string(f)) != folded {
				t.Fatalf("%U and %U differ", r, f)
			}
		}
	}
	letters := []rune("aAkK\u212asS\u017fiI\u0130\u0131.-ёЁßẞθΘϑϴ")
	rnd := rand.New(rand.NewPCG(1, 2))
	name := func() string {
		s := make([]rune, rnd.IntN(3))
		for i := range s {
			s[i] = letters[rnd.IntN(len(letters))]
		}
		return string(s)
	}
	for range 100_000 {
		a, b := name(), name()
		if strings.EqualFold(a, b) != (FoldDomain(a) == FoldDomain(b)) {
			t.Fatalf("%q and %q", a, b)
		}
	}
}

func TestFoldDomainOfLowerCaseDoesNotAllocate(t *testing.T) {
	var folded string
	if n := testing.AllocsPerRun(100, func() { folded = FoldDomain("shop.example") }); n != 0 || folded != "shop.example" {
		t.Fatal(n, folded)
	}
}
