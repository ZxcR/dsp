package exchange

import (
	"math/bits"
	"time"
)

// hist counts latencies in microseconds with an error below 1/128: exact up to
// 255, then 128 buckets for each power of two.
type hist struct {
	counts []uint32
	n      uint64
	max    int64
}

func bucketOf(us int64) int {
	shift := max(0, bits.Len64(uint64(us))-8)
	return shift*128 + int(us>>shift)
}

// upperOf is the largest value of a bucket.
func upperOf(i int) int64 {
	if i < 256 {
		return int64(i)
	}
	shift := i/128 - 1
	return int64(i-shift*128+1)<<shift - 1
}

func (h *hist) add(us int64) {
	us = max(us, 0)
	i := bucketOf(us)
	if i >= len(h.counts) {
		h.counts = append(h.counts, make([]uint32, i+1-len(h.counts))...)
	}
	h.counts[i]++
	h.n++
	h.max = max(h.max, us)
}

func (h *hist) merge(o *hist) {
	if len(o.counts) > len(h.counts) {
		h.counts = append(h.counts, make([]uint32, len(o.counts)-len(h.counts))...)
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.max = max(h.max, o.max)
}

// percentile is the value of rank ceil(n * perMille / 1000) among n values and
// missing more above all of them; -1 if that rank is one of the missing.
func (h *hist) percentile(perMille, missing uint64) int64 {
	rank := ((h.n+missing)*perMille + 999) / 1000
	if rank == 0 {
		return 0
	}
	seen := uint64(0)
	for i, c := range h.counts {
		seen += uint64(c)
		if seen >= rank {
			return min(upperOf(i), h.max)
		}
	}
	return -1
}

// Counts are the requests of a part of a run.
type Counts struct {
	Scheduled uint64 `json:"scheduled"`
	Sent      uint64 `json:"sent"`
	// Unsent were not sent because too many wait for an answer.
	Unsent uint64 `json:"unsent"`
	// Lagged were sent more than 5 ms after the moment of the schedule.
	Lagged  uint64 `json:"lagged"`
	Won     uint64 `json:"won"`
	Lost    uint64 `json:"lost"`
	Nobid   uint64 `json:"nobid"` // answers 204
	Invalid uint64 `json:"invalid"`
	Timeout uint64 `json:"timeout"` // rows with the outcome timeout
	// Late were answered later than tmax or not at all, invalid ones included.
	Late uint64 `json:"late"`
	// Errors had no answer: the connection failed or the wait ended.
	Errors uint64 `json:"errors"`
}

func (c *Counts) done() uint64 { return c.Won + c.Lost + c.Nobid + c.Invalid + c.Timeout }

// Summary of a part of a run. Latency is from the moment of the schedule.
type Summary struct {
	Counts
	P50Us    int64   `json:"p50_us"`
	P90Us    int64   `json:"p90_us"`
	P99Us    int64   `json:"p99_us"`
	P999Us   int64   `json:"p999_us"`
	MaxUs    int64   `json:"max_us"`
	MaxLagUs int64   `json:"max_lag_us"`
	LagShare float64 `json:"lag_share"` // lagged and unsent of scheduled
}

type tally struct {
	Counts
	latency hist
	maxLag  time.Duration
	// What the verdict of a step needs: how many sends have begun, of the lagged
	// ones those answered and answered late, and, in a segment only, the
	// latencies of those that left on time.
	started, lagDone, lagLate uint64
	onTime                    hist
}

func (t *tally) summary() Summary {
	s := Summary{
		Counts: t.Counts,
		P50Us:  t.latency.percentile(500, 0), P90Us: t.latency.percentile(900, 0),
		P99Us: t.latency.percentile(990, 0), P999Us: t.latency.percentile(999, 0),
		MaxUs: t.latency.max, MaxLagUs: t.maxLag.Microseconds(),
	}
	if t.Scheduled > 0 {
		s.LagShare = float64(t.Lagged+t.Unsent) / float64(t.Scheduled)
	}
	return s
}

// above tells whether more than 1 of 100 is bad.
func above(bad, all uint64) bool { return bad*100 > all }
