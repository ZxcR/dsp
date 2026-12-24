package pool

import (
	"bytes"
	"encoding/json"
	"math"
	"math/big"
	"runtime"
	"slices"
	"testing"

	"dsp-lab/lab/internal/choices"
	"dsp-lab/lab/internal/market"
	"dsp-lab/lab/internal/rng"
	"dsp-lab/lab/internal/settings"
)

const campaigns = 50_000

func build(t *testing.T, size int, sets ...string) (*settings.Run, *market.Model, *Pool) {
	t.Helper()
	return buildRun(t, size, 0, sets...)
}

func buildRun(t *testing.T, size int, number uint64, sets ...string) (*settings.Run, *market.Model, *Pool) {
	t.Helper()
	files, err := settings.Load("../../../configs", "laptop", nil)
	if err != nil {
		t.Fatal(err)
	}
	run, err := files.Resolve("", sets)
	if err != nil {
		t.Fatal(err)
	}
	m, err := market.New(run.Traffic, campaigns)
	if err != nil {
		t.Fatal(err)
	}
	p, err := Build(m, run.Exchanges, Options{
		Size: size, Advertisers: run.Keys.Seed.Advertisers, TmaxMs: run.Keys.TmaxDefaultMs, Run: number,
	})
	if err != nil {
		t.Fatal(err)
	}
	return run, m, p
}

type sentRequest struct {
	ID  string
	At  int
	Imp []struct {
		ID       string
		BidFloor json.Number
		Banner   *struct{ W, H int }
		Video    *struct{ W, H int }
	}
	Site struct {
		Domain string
		Cat    []string
	}
	Device struct {
		Geo        struct{ Region string }
		DeviceType int
		OS         string
		Language   string
		DNT, LMT   int
	}
	User struct {
		BuyerUID string
	}
	Regs struct {
		Coppa int
		Ext   struct{ GDPR int }
	}
	BCat   []string
	BAdv   []string
	Source struct{ TID string }
	Ext    struct {
		SentMs int64 `json:"sent_ms"`
	}
}

func parse(t *testing.T, body []byte) sentRequest {
	t.Helper()
	var q sentRequest
	if err := json.Unmarshal(body, &q); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	return q
}

func same(t *testing.T, a, b *Pool) bool {
	t.Helper()
	var x, y []byte
	for i := range a.Len() {
		x = a.Append(x[:0], i, uint64(i), 1_900_000_000_000)
		y = b.Append(y[:0], i, uint64(i), 1_900_000_000_000)
		if !bytes.Equal(x, y) || *a.Entry(i) != *b.Entry(i) {
			return false
		}
	}
	return a.Len() == b.Len()
}

func TestOneSeedOneTraffic(t *testing.T) {
	_, _, a := build(t, 3000)
	_, _, b := build(t, 3000)
	_, _, c := build(t, 3000, "market.seed=2")
	if !same(t, a, b) {
		t.Error("one seed gave two pools")
	}
	if same(t, a, c) || a.RequestID(1) == c.RequestID(1) {
		t.Error("two seeds gave one pool")
	}
}

// Two runs of one seed send the same traffic under different numbers.
func TestRunsDoNotRepeatIDs(t *testing.T) {
	_, _, first := buildRun(t, 1000, 1)
	_, _, second := buildRun(t, 1000, 2)
	ids := map[string]bool{}
	var x, y []byte
	for i := range first.Len() {
		seq := uint64(i)
		for _, id := range []string{first.RequestID(seq), second.RequestID(seq)} {
			if ids[id] {
				t.Fatalf("id %s is repeated", id)
			}
			ids[id] = true
		}
		x = first.Append(x[:0], i, seq, 1_900_000_000_000)
		y = second.Append(y[:0], i, seq, 1_900_000_000_000)
		same := bytes.ReplaceAll(y, []byte(second.RequestID(seq)), []byte(first.RequestID(seq)))
		if !bytes.Equal(x, same) || *first.Entry(i) != *second.Entry(i) {
			t.Fatalf("the traffic of the runs differs: %s %s", x, y)
		}
	}
}

// The full pool: every request is valid, matches its entry, the shares are those
// of the settings and the memory fits.
func TestFullPool(t *testing.T) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	run, m, p := build(t, 0)
	runtime.GC()
	runtime.ReadMemStats(&after)
	tr := run.Traffic

	n := p.Len()
	if n != choices.PoolSize || n < 100_000 {
		t.Fatalf("%d requests", n)
	}
	held := int(after.HeapAlloc) - int(before.HeapAlloc)
	t.Logf("pool: %d requests, %.0f bytes a request, MemoryBytes %.1f MB, heap growth %.1f MB",
		n, float64(p.MemoryBytes())/float64(n), float64(p.MemoryBytes())/1e6, float64(held)/1e6)
	if p.MemoryBytes() > 300e6 || held > 300e6 {
		t.Errorf("the pool takes more than 300 MB")
	}

	sizes := map[string]int{}
	devices, auctions := map[int]int{}, map[int]int{}
	var suitable, unsuitable, known, consent, video, exchange0 int
	var lmt, dnt, coppa, gdpr int
	var body []byte
	for i := range n {
		e := p.Entry(i)
		body = p.Append(body[:0], i, uint64(i), 1_900_000_000_123)
		q := parse(t, body)
		if q.ID != p.RequestID(uint64(i)) || q.Source.TID != q.ID || len(q.ID) != 32 || q.Ext.SentMs != 1_900_000_000_123 {
			t.Fatalf("slots: %s", body)
		}
		if len(q.Imp) != 1 || q.Imp[0].ID != ImpID || q.At != int(e.AuctionType) {
			t.Fatalf("imp: %s", body)
		}
		if (q.Imp[0].Banner != nil) != e.Banner || (q.Imp[0].Video != nil) == e.Banner {
			t.Fatalf("banner: %s", body)
		}
		size := m.Size(e.Size)
		if e.Banner && (q.Imp[0].Banner.W != size.Width || q.Imp[0].Banner.H != size.Height) {
			t.Fatalf("size: %s", body)
		}
		if q.Site.Domain != m.DomainName(e.Domain) || q.Device.Geo.Region != market.RegionName(e.Region) ||
			q.Device.DeviceType != int(e.Device) || q.BAdv[1] != market.AdvertiserDomain(e.BlockedAdvertiser) ||
			q.BCat[2] != market.AdvertiserCategory(int(e.BlockedCategory)) {
			t.Fatalf("entry %+v: %s", e, body)
		}
		if (q.User.BuyerUID != "") != e.Known || (e.Known && q.User.BuyerUID != m.UserID(e.User)) {
			t.Fatalf("user: %s", body)
		}
		forbidden := q.Device.LMT + q.Device.DNT + q.Regs.Coppa + q.Regs.Ext.GDPR
		if (forbidden == 0) != e.Consent {
			t.Fatalf("consent: %s", body)
		}
		floor, err := q.Imp[0].BidFloor.Float64()
		if err != nil || e.FloorMicros <= 0 || math.Abs(floor*1000-float64(e.FloorMicros)) > 1 {
			t.Fatalf("floor %v %d", floor, e.FloorMicros)
		}

		lmt, dnt, coppa, gdpr = lmt+q.Device.LMT, dnt+q.Device.DNT, coppa+q.Regs.Coppa, gdpr+q.Regs.Ext.GDPR
		devices[q.Device.DeviceType]++
		auctions[q.At]++
		if e.Known {
			known++
		}
		if e.Consent {
			consent++
		}
		if e.Exchange == 0 {
			exchange0++
		}
		switch {
		case e.Suitable:
			suitable++
			sizes[sizeName(size)]++
		case !e.Banner:
			video++
			unsuitable++
		default:
			unsuitable++
		}
	}

	// share must be within 4 standard errors; users of the same kind repeat, so
	// shares of users have a wider one.
	share := func(name string, got, of int, want, factor float64) {
		limit := factor * 4 * math.Sqrt(want*(1-want)/float64(of))
		if g := float64(got) / float64(of); math.Abs(g-want) > limit {
			t.Errorf("share of %s is %.4f, want %.4f +- %.4f", name, g, want, limit)
		}
	}
	share("unsuitable", unsuitable, n, tr.UnsuitableShare, 1)
	share("video among unsuitable", video, unsuitable, choices.UnsuitableVideoPercent/100.0, 1)
	share("known", known, n, tr.UserKnownShare, 1.5)
	share("consent", consent, n, tr.ConsentShare, 1.5)
	share("first exchange", exchange0, n, 0.5, 1)
	for name, got := range map[string]int{"lmt": lmt, "dnt": dnt, "coppa": coppa, "gdpr": gdpr} {
		share(name+" among requests without consent", got, n-consent, 0.25, 1.5)
	}
	for key, want := range tr.Sizes {
		share("size "+key, sizes[key], suitable, want, 1)
	}
	for code, want := range tr.DeviceTypes {
		share("device", devices[code], n, want, 1.5)
	}
	for code, want := range tr.AuctionType {
		share("auction type", auctions[code], n, want, 1)
	}

	// The average true CTR over the traffic, hours of a day and campaigns.
	sum, count := 0.0, 0
	for i := range n {
		e := p.Entry(i)
		if !e.Suitable {
			continue
		}
		r := rng.New("test", uint64(i))
		for range 4 {
			sum += m.CTR(e.Attrs, uint32(1+r.IntN(campaigns)), m.PickHour(&r), uint64(i))
			count++
		}
	}
	mean := sum / float64(count)
	t.Logf("average true CTR %.6f, base_ctr %v (%+.2f %%)", mean, tr.BaseCTR, 100*(mean/tr.BaseCTR-1))
	if math.Abs(mean/tr.BaseCTR-1) > 0.02 {
		t.Errorf("average true CTR %v, want %v within 2 %%", mean, tr.BaseCTR)
	}
}

func sizeName(s market.Size) string {
	var b []byte
	b, _ = json.Marshal(s.Width)
	h, _ := json.Marshal(s.Height)
	return string(b) + "x" + string(h)
}

func TestSendDoesNotAllocate(t *testing.T) {
	_, _, p := build(t, 100)
	dst := make([]byte, 0, 4096)
	seq := uint64(0)
	if n := testing.AllocsPerRun(1000, func() {
		seq++
		dst = p.Append(dst[:0], p.Index(seq), seq, 1_900_000_000_000)
	}); n != 0 {
		t.Errorf("%v allocations a request", n)
	}
	if p.RequestID(1) == p.RequestID(101) {
		t.Error("a repeated request of the pool must get a new id")
	}
}

// Badv is what the body of the request says.
func TestBadv(t *testing.T) {
	_, _, p := build(t, 200)
	for i := range 200 {
		var q struct {
			Badv []string `json:"badv"`
		}
		if err := json.Unmarshal(p.Append(nil, i, uint64(i), 1_767_614_400_000), &q); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(q.Badv, p.Badv(i)) {
			t.Fatal(i, q.Badv, p.Badv(i))
		}
	}
}

// The floor that the exchange charges at least is not below imp.bidfloor of the
// request.
func TestFloorIsNotBelowBidFloor(t *testing.T) {
	_, _, p := build(t, 2000)
	for i := range p.Len() {
		var q sentRequest
		if err := json.Unmarshal(p.Append(nil, i, uint64(i), 1_767_614_400_000), &q); err != nil {
			t.Fatal(err)
		}
		cpm, ok := new(big.Rat).SetString(q.Imp[0].BidFloor.String())
		if !ok || big.NewRat(p.Entry(i).FloorMicros, 1000).Cmp(cpm) < 0 {
			t.Fatal(i, q.Imp[0].BidFloor, p.Entry(i).FloorMicros)
		}
	}
}
