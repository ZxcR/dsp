package money

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"testing"
)

const maxStr = "9223372036854775.807" // CPM price of math.MaxInt64 micro-units

func TestExampleOfTheSpec(t *testing.T) {
	const cpm, micros = "42.7", int64(42700)
	for name, f := range map[string]func(string) (int64, error){
		"bidfloor": MicrosFromBidFloor, "auction price": MicrosFromAuctionPrice,
	} {
		if got, err := f(cpm); err != nil || got != micros {
			t.Errorf("%s: %s gave %d, %v", name, cpm, got, err)
		}
	}
	if got, err := CPMFromMicros(micros); err != nil || got != cpm {
		t.Errorf("CPMFromMicros(%d) = %q, %v", micros, got, err)
	}
}

func TestParsedPrices(t *testing.T) {
	tests := []struct {
		in           string
		floor, price int64 // bidfloor (ceil) and auction price (half up)
	}{
		{"0", 0, 0},
		{"-0", 0, 0},
		{"-0.000e5", 0, 0},
		{"1", 1000, 1000},
		{"18.5", 18500, 18500},
		{"42.70", 42700, 42700},
		{"1e+06", 1000000000, 1000000000},
		{"42.700000000000003", 42701, 42700},
		{"42.699999999999996", 42700, 42700},
		{"0.001", 1, 1},
		{"0.0000000001", 1, 0},
		{"0.0004999999999999999", 1, 0},
		{"0.0005", 1, 1},
		{"0.0014999999999999999999999999999", 2, 1},
		{"0.0015", 2, 2},
		{"0.0010000000000000000000000000001", 2, 1},
		{"0.00100000000000000000000000000000", 1, 1},
		{"0.00005", 1, 0}, // the first dropped digit is a zero, not the 5
		{"4.27e1", 42700, 42700},
		{"4.27E+1", 42700, 42700},
		{"427e-1", 42700, 42700},
		{"0.0000427e6", 42700, 42700},
		{"42700000e-006", 42700, 42700},
		{"5e-4", 1, 1},
		{"4e-4", 1, 0},
		{"1e-999999999", 1, 0},
		{"5e-99999999999999999999999999", 1, 0},
		{"0e999999999", 0, 0},
		{"0e99999999999999999999999999", 0, 0},
		{maxStr, math.MaxInt64, math.MaxInt64},
		{"9223372036854775.8064", math.MaxInt64, math.MaxInt64 - 1},
		{"9223372036854775.8070", math.MaxInt64, math.MaxInt64},
	}
	for _, tt := range tests {
		if got, err := MicrosFromBidFloor(tt.in); err != nil || got != tt.floor {
			t.Errorf("MicrosFromBidFloor(%q) = %d, %v; want %d", tt.in, got, err, tt.floor)
		}
		if got, err := MicrosFromAuctionPrice(tt.in); err != nil || got != tt.price {
			t.Errorf("MicrosFromAuctionPrice(%q) = %d, %v; want %d", tt.in, got, err, tt.price)
		}
	}
}

func TestRejectedPrices(t *testing.T) {
	long := strings.Repeat("9", 1<<20)
	tests := []struct {
		in   string
		want error
	}{
		{"", ErrSyntax}, {" ", ErrSyntax}, {" 1", ErrSyntax}, {"1 ", ErrSyntax}, {"1\n", ErrSyntax},
		{"NaN", ErrSyntax}, {"Inf", ErrSyntax}, {"-Inf", ErrSyntax}, {"Infinity", ErrSyntax}, {"null", ErrSyntax},
		{"0x10", ErrSyntax}, {"0x1p4", ErrSyntax}, {"1_000", ErrSyntax}, {"1,5", ErrSyntax}, {`"1"`, ErrSyntax},
		{"+1", ErrSyntax}, {".5", ErrSyntax}, {"5.", ErrSyntax}, {"05", ErrSyntax}, {"-", ErrSyntax},
		{"--1", ErrSyntax}, {"1.2.3", ErrSyntax}, {"1e", ErrSyntax}, {"1e+", ErrSyntax}, {"1e1.5", ErrSyntax},
		{"e5", ErrSyntax}, {"1f", ErrSyntax}, {"١", ErrSyntax}, {"${AUCTION_PRICE}", ErrSyntax},
		{long + "x", ErrSyntax},
		{"-1", ErrNegative}, {"-0.0000000001", ErrNegative}, {"-1e-999999999", ErrNegative},
		{"-1e999999999", ErrNegative},
		{"9223372036854775.808", ErrRange}, {"9223372036854776", ErrRange}, {"1e16", ErrRange},
		{"18446744073709551.616", ErrRange}, {"1e999999999", ErrRange},
		{"1e99999999999999999999999999", ErrRange}, {long, ErrRange},
	}
	for _, tt := range tests {
		for _, f := range []func(string) (int64, error){MicrosFromBidFloor, MicrosFromAuctionPrice} {
			if got, err := f(tt.in); !errors.Is(err, tt.want) || got != 0 {
				t.Errorf("input %.40q: got %d, %v; want %v", tt.in, got, err, tt.want)
			}
		}
	}
}

// Rounding up past the largest amount must fail and not wrap around.
func TestRoundingOverflow(t *testing.T) {
	for _, in := range []string{"9223372036854775.8071", "9223372036854775.8070000000001"} {
		if got, err := MicrosFromBidFloor(in); !errors.Is(err, ErrRange) {
			t.Errorf("MicrosFromBidFloor(%q) = %d, %v", in, got, err)
		}
	}
	if got, err := MicrosFromAuctionPrice("9223372036854775.8075"); !errors.Is(err, ErrRange) {
		t.Errorf("MicrosFromAuctionPrice = %d, %v", got, err)
	}
}

func TestErrorsDoNotQuoteTheInput(t *testing.T) {
	for _, in := range []string{"secretvalue", "-777777", "777777e777"} {
		_, err := MicrosFromAuctionPrice(in)
		if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "777") {
			t.Errorf("input %q: error %v", in, err)
		}
	}
}

func TestHugeInputsDoNotAllocate(t *testing.T) {
	inputs := []string{"1e999999999", "1e-999999999", "0e999999999", "0." + strings.Repeat("0", 1<<20) + "1"}
	for _, in := range inputs {
		allocs := testing.AllocsPerRun(1, func() {
			_, _ = MicrosFromBidFloor(in)
			_, _ = MicrosFromAuctionPrice(in)
		})
		if allocs != 0 {
			t.Errorf("input of %d bytes: %v allocations", len(in), allocs)
		}
	}
}

func TestCPMFromMicros(t *testing.T) {
	tests := map[int64]string{
		0: "0", 1: "0.001", 10: "0.01", 100: "0.1", 999: "0.999", 1000: "1", 1001: "1.001",
		1050: "1.05", 18500: "18.5", 5000000: "5000", math.MaxInt64: maxStr,
	}
	for in, want := range tests {
		if got, err := CPMFromMicros(in); err != nil || got != want {
			t.Errorf("CPMFromMicros(%d) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []int64{-1, -1000, math.MinInt64} {
		if got, err := CPMFromMicros(in); !errors.Is(err, ErrNegative) || got != "" {
			t.Errorf("CPMFromMicros(%d) = %q, %v", in, got, err)
		}
	}
}

func TestFormatThenParseIsIdentity(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		micros := rng.Int64() >> rng.IntN(63)
		s, err := CPMFromMicros(micros)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range []func(string) (int64, error){MicrosFromBidFloor, MicrosFromAuctionPrice} {
			if got, err := f(s); err != nil || got != micros {
				t.Fatalf("%d -> %q -> %d, %v", micros, s, got, err)
			}
		}
	}
}

// The price of a bid comes back as the bid, and no price at or below it comes
// back as more than the bid.
func TestAuctionPriceDoesNotExceedTheBid(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	parsed := func(s string) int64 {
		got, err := MicrosFromAuctionPrice(s)
		if err != nil {
			t.Fatalf("MicrosFromAuctionPrice(%q): %v", s, err)
		}
		return got
	}
	format := func(micros int64) string {
		s, err := CPMFromMicros(micros)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	check := func(bid int64) {
		price := format(bid)
		if got := parsed(price); got != bid {
			t.Fatalf("bid %d, price %q: %d", bid, price, got)
		}
		lower := []string{format(rng.Int64N(bid)), format(bid - 1)}
		// Just below the price of the bid: (bid-1) thousandths and more digits.
		prefix := format(bid - 1)
		if !strings.Contains(prefix, ".") {
			prefix += "."
		}
		whole, fraction, _ := strings.Cut(prefix, ".")
		prefix = whole + "." + fraction + strings.Repeat("0", 3-len(fraction))
		lower = append(lower, prefix+"4999999999", prefix+"5", prefix+"9999999999")
		for _, s := range lower {
			if got := parsed(s); got > bid {
				t.Fatalf("bid %d, lower price %q: %d", bid, s, got)
			}
		}
	}
	for _, bid := range []int64{1, 2, 999, 1000, 1001, 42700, math.MaxInt64} {
		check(bid)
	}
	for range 20000 {
		check(1 + rng.Int64N(math.MaxInt64)>>rng.IntN(62))
	}
}

// Compares both roundings with exact rational arithmetic on random numbers.
func TestRoundingAgainstRationals(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	digits := func(n int) string {
		var b strings.Builder
		for range n {
			b.WriteByte("0000123456789999555"[rng.IntN(19)])
		}
		return b.String()
	}
	for range 50000 {
		s := strconv.Itoa(rng.IntN(100000))
		if n := rng.IntN(25); n > 0 {
			s += "." + digits(n)
		}
		if rng.IntN(2) == 0 {
			s += "e" + strconv.Itoa(rng.IntN(21)-10)
		}
		exact, ok := new(big.Rat).SetString(s)
		if !ok {
			t.Fatalf("bad test input %q", s)
		}
		exact.Mul(exact, big.NewRat(1000, 1))
		floor := func(r *big.Rat) *big.Int { return new(big.Int).Div(r.Num(), r.Denom()) }
		ceil := floor(exact)
		if !exact.IsInt() {
			ceil.Add(ceil, big.NewInt(1))
		}
		halfUp := floor(new(big.Rat).Add(exact, big.NewRat(1, 2)))

		check := func(name string, f func(string) (int64, error), want *big.Int) {
			got, err := f(s)
			switch {
			case !want.IsInt64():
				if !errors.Is(err, ErrRange) {
					t.Fatalf("%s(%q) = %d, %v; want out of range", name, s, got, err)
				}
			case err != nil || got != want.Int64():
				t.Fatalf("%s(%q) = %d, %v; want %s", name, s, got, err, want)
			}
		}
		check("MicrosFromBidFloor", MicrosFromBidFloor, ceil)
		check("MicrosFromAuctionPrice", MicrosFromAuctionPrice, halfUp)
	}
}

// Invariant I7: no binary fractions in this package.
func TestNoFloatingPoint(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, e.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			var bad bool
			switch n := n.(type) {
			case *ast.Ident:
				bad = n.Name == "float32" || n.Name == "float64" || n.Name == "ParseFloat"
			case *ast.BasicLit:
				bad = n.Kind == token.FLOAT || (n.Kind == token.STRING && n.Value == `"math/big"`)
			}
			if bad {
				t.Errorf("%s: floating point", fset.Position(n.Pos()))
			}
			return true
		})
	}
}
