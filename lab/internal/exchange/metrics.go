package exchange

import (
	"github.com/prometheus/client_golang/prometheus"

	"dsp-lab/lab/internal/answer"
	"dsp-lab/lab/internal/truth"
)

// Metrics of the exchange, for the panel "Exchange". One value serves all runs.
type Metrics struct {
	requests *prometheus.CounterVec // exchange, result
	latency  *prometheus.HistogramVec
	invalid  *prometheus.CounterVec
	lag      prometheus.Histogram
	unsent   prometheus.Counter
	inflight prometheus.Gauge
	offered  prometheus.Gauge
	running  prometheus.Gauge
	rows     *prometheus.CounterVec // result
}

// NewMetrics makes the metrics; Register adds them to a registry.
func NewMetrics() *Metrics {
	// The bounds of TZ 8, in seconds.
	bounds := []float64{0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.003, 0.005, 0.008, 0.012, 0.02, 0.03, 0.045,
		0.06, 0.08, 0.1, 0.15, 0.25}
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lab_requests_total", Help: "Bid requests by the outcome of truth.auctions, warm-up included.",
		}, []string{"exchange", "result"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "lab_latency_seconds", Help: "From the moment of the schedule to the whole answer.", Buckets: bounds,
		}, []string{"exchange"}),
		invalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lab_invalid_total", Help: "Invalid answers by the reason.",
		}, []string{"reason"}),
		lag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "lab_send_lag_seconds", Help: "How late a request is sent against the schedule.", Buckets: bounds,
		}),
		unsent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lab_unsent_total", Help: "Requests not sent because too many wait for an answer.",
		}),
		inflight: prometheus.NewGauge(prometheus.GaugeOpts{Name: "lab_inflight", Help: "Requests without an answer yet."}),
		offered:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "lab_offered_rps", Help: "Rate of the schedule now."}),
		running:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "lab_run_active", Help: "1 while a run sends."}),
		rows: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lab_truth_rows_total", Help: "Rows of truth.auctions: added and written.",
		}, []string{"result"}),
	}
	for _, r := range answer.Reasons {
		m.invalid.WithLabelValues(string(r))
	}
	return m
}

// Register adds the metrics to reg.
func (m *Metrics) Register(reg prometheus.Registerer) {
	reg.MustRegister(m.requests, m.latency, m.invalid, m.lag, m.unsent, m.inflight, m.offered, m.running, m.rows)
}

// exchangeMetrics are the series of one exchange, found once for a run.
type exchangeMetrics struct {
	won, lost, nobid, invalid, timeout prometheus.Counter
	latency                            prometheus.Observer
}

func (m *Metrics) forExchange(name string) exchangeMetrics {
	c := func(result string) prometheus.Counter { return m.requests.WithLabelValues(name, result) }
	return exchangeMetrics{
		won: c(truth.Won), lost: c(truth.Lost), nobid: c(truth.Nobid), invalid: c(truth.Invalid),
		timeout: c(truth.Timeout), latency: m.latency.WithLabelValues(name),
	}
}

func (e *exchangeMetrics) count(outcome string) {
	switch outcome {
	case truth.Won:
		e.won.Inc()
	case truth.Lost:
		e.lost.Inc()
	case truth.Nobid:
		e.nobid.Inc()
	case truth.Invalid:
		e.invalid.Inc()
	default:
		e.timeout.Inc()
	}
}
