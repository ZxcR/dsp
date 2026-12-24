package targeting

import (
	"math/rand/v2"
	"runtime"
	"testing"
)

// 50 000 campaigns with 80 regions and 300 categories, as configs/traffic.yaml
// has them. restrict is chosen to give about 290 matches, as in TZ 6.1.
var benchShape = shape{restrict: 0.515, regions: 80, cats: 300, segments: 2000}

func benchRequests(r *rand.Rand) (requests []Request, domains []string) {
	for len(requests) < 1024 {
		q, domain := randomRequest(r, benchShape)
		if q.Exchange == 0 || len(q.Sizes) == 0 {
			continue
		}
		q.Sizes = q.Sizes[:1]
		requests, domains = append(requests, q), append(domains, domain)
	}
	return requests, domains
}

func BenchmarkSearch(b *testing.B) {
	r := rand.New(rand.NewPCG(5, 6))
	x, _ := Build(randomCampaigns(r, 50000, benchShape))
	requests, domains := benchRequests(r)
	dst, scratch := make(Set, x.Words()), make(Set, x.Words())
	for _, withDomains := range []bool{false, true} {
		name := "match"
		if withDomains {
			name = "match+domains"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var i, found int
			for b.Loop() {
				set := x.Match(dst, scratch, &requests[i%len(requests)])
				if withDomains {
					x.FilterDomains(set, domains[i%len(domains)])
				}
				found += set.Count()
				i++
			}
			b.ReportMetric(float64(found)/float64(i), "matches/op")
		})
	}
}

func BenchmarkBuild(b *testing.B) {
	campaigns := randomCampaigns(rand.New(rand.NewPCG(5, 6)), 50000, benchShape)
	b.ReportAllocs()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	x, _ := Build(campaigns)
	runtime.GC()
	runtime.ReadMemStats(&after)
	// Heap kept by the index, the campaigns themselves aside.
	size := float64(after.HeapAlloc) - float64(before.HeapAlloc)
	runtime.KeepAlive(x)
	for b.Loop() {
		x, _ = Build(campaigns)
	}
	runtime.KeepAlive(x)
	b.ReportMetric(size/(1<<20), "index-MiB")
}
