package exchange

import (
	"dsp-lab/lab/internal/answer"
	"dsp-lab/lab/internal/truth"
)

// States of a run.
const (
	StatePreparing = "preparing" // the market and the pool are being built
	StateRunning   = "running"
	StateStopping  = "stopping" // no more sending; answers and rows are awaited
	StateDone      = "done"
	StateFailed    = "failed" // the run could not work, see Error
)

// Who ended the steps of a ramp, and the verdicts of a step. All but ok end the
// ramp.
const (
	VerdictOK     = "ok"
	VerdictBidder = "bidder" // a limit of stop_when is broken, the schedule kept
	// VerdictGenerator: the generator did not keep its schedule, and what left
	// on time was within the limits.
	VerdictGenerator = "generator"
	// VerdictUnclear: the measurement cannot tell who is to blame.
	VerdictUnclear = "unclear"
)

// Second is the requests scheduled in one second of a run, whenever their
// answers came.
type Second struct {
	Second  int  `json:"second"` // from the start of the run
	Warmup  bool `json:"warmup"`
	Segment int  `json:"segment"` // -1 in the warm-up
	Summary
}

// Segment is the warm-up, a step of step, a phase of spike or the whole
// measurement of const and day.
type Segment struct {
	Index   int     `json:"index"`
	Name    string  `json:"name"`
	RPS     int     `json:"rps"`
	StartS  float64 `json:"start_s"`
	EndS    float64 `json:"end_s"`
	Verdict string  `json:"verdict,omitempty"` // only steps are judged
	Summary
}

// Ramp is the finding of load.shape step.
type Ramp struct {
	LastOKRPS int `json:"last_ok_rps"` // 0 if no step passed
	// LastOKValid: the steps that passed count, whatever makes the run invalid
	// from the step that stopped it on. LastOKRPS may be reported then.
	LastOKValid bool   `json:"last_ok_valid"`
	StoppedBy   string `json:"stopped_by,omitempty"`
	StoppedRPS  int    `json:"stopped_rps,omitempty"`
}

// Example is an invalid answer, without tokens and numbers of the user.
type Example struct {
	Reason    answer.Reason `json:"reason"`
	RequestID string        `json:"request_id"`
	Exchange  string        `json:"exchange"`
	Status    int           `json:"status"`
	Warmup    bool          `json:"warmup"`
	Body      string        `json:"body"`
}

// TransportError is the requests without an answer for one kind of error.
type TransportError struct {
	Kind  string `json:"kind"` // dial, read, write, closed, wait or other
	Count uint64 `json:"count"`
	First string `json:"first"` // the first text, without tokens and numbers of the user
}

// Status of the run.
type Status struct {
	State    string `json:"state"`
	Run      uint64 `json:"run,omitempty"`
	RunID    string `json:"run_id,omitempty"`
	Scenario string `json:"scenario,omitempty"`
	StartMs  int64  `json:"start_ms,omitempty"` // 0 while preparing
	Error    string `json:"error,omitempty"`
	Counts   Counts `json:"counts"` // warm-up included
	// RecentP99Us is the p99 of the last 10 seconds of the measurement, only
	// while running: 0 if there is none yet, -1 if above every answer.
	RecentP99Us int64 `json:"recent_p99_us,omitempty"`
}

// ReasonBehind starts every invalid reason about a generator that did not keep
// its schedule.
const ReasonBehind = "the generator was behind its schedule"

// Result of a run that has ended.
type Result struct {
	Status
	Seed      uint64 `json:"seed"`
	Campaigns int    `json:"campaigns"`
	TmaxMs    int    `json:"tmax_ms"`
	TimeScale int    `json:"time_scale"`
	EpochMs   int64  `json:"epoch_ms"`
	EndMs     int64  `json:"end_ms"`
	Stopped   bool   `json:"stopped"` // by request, before the end of the plan

	Valid          bool     `json:"valid"`
	InvalidReasons []string `json:"invalid_reasons,omitempty"`

	Total   Summary   `json:"total"` // the measurement, without the warm-up
	Warmup  Summary   `json:"warmup"`
	Segs    []Segment `json:"segments"`
	Seconds []Second  `json:"seconds"`
	Ramp    *Ramp     `json:"ramp,omitempty"`

	Truth    truth.Report `json:"truth"`
	Examples []Example    `json:"invalid_examples,omitempty"`
	// TransportErrors explain Errors of the counts.
	TransportErrors []TransportError `json:"transport_errors,omitempty"`
	SkippedFaults   []string         `json:"skipped_faults,omitempty"`
}
