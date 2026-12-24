package targeting

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
)

// 50 000 campaigns with 80 regions and 300 categories, as configs/traffic.yaml
// has them. restrict is chosen to give a few hundred matches, about 290 in TZ 6.1.
var benchShape = shape{restrict: 0.515, regions: 80, cats: 300, segments: 2000}

func benchRequests(r *rand.Rand, segments int) (requests []Request, domains []string) {
	for len(requests) < 1024 {
		q, domain := randomRequest(r, benchShape, segments)
		if q.Exchange == 0 || len(q.Sizes) == 0 {
			continue
		}
		q.Sizes = q.Sizes[:1]
		requests, domains = append(requests, q), append(domains, domain)
	}
	return requests, domains
}

// The 60 segments are those of the reference table of TZ 6.1.
func BenchmarkSearch(b *testing.B) {
	x, _ := Build(randomCampaigns(rand.New(rand.NewPCG(5, 6)), 50000, benchShape))
	dst, scratch := make(Set, x.Words()), make(Set, x.Words())
	for _, segments := range []int{0, 60} {
		requests, domains := benchRequests(rand.New(rand.NewPCG(7, 8)), segments)
		for _, withDomains := range []bool{false, true} {
			name := fmt.Sprintf("segments=%d/match", segments)
			if withDomains {
				name += "+domains"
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
