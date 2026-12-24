package obs

// LatencyBuckets are the upper bounds, in seconds, of the latency histograms
// (TZ 8).
var LatencyBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.003, 0.005, 0.008, 0.012,
	0.020, 0.030, 0.045, 0.060, 0.080, 0.100, 0.150, 0.250,
}
