// Package record is what is known of one run: lab run writes it to
// runs/<run_id>/run.json, and verify, report and compare read only that.
package record

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/truth"
)

// File of a record in the folder of its run.
const File = "run.json"

// Format is the format of the records that are written now. In a record without
// it the logs were not searched for addresses and User-Agents, and the
// processor time of the services besides bidder and lab was not read. Before
// formatControl no run changed campaigns or paused them.
const Format = 2

const formatControl = 2

// Record of one run.
type Record struct {
	Format   int    `json:"format,omitempty"`
	RunID    string `json:"run_id"`
	Run      uint64 `json:"run"`
	Scenario string `json:"scenario"`
	// Shape is load.shape; RPS is load.rps, or start_rps of step.
	Shape string `json:"shape"`
	RPS   int    `json:"rps"`
	Seed  uint64 `json:"seed"`
	// Sets are the replacements of --set, those of a variant among them; Variant
	// names what differs from the base of an ab.
	Sets    []string `json:"sets,omitempty"`
	Variant []string `json:"variant,omitempty"`
	Verify  []string `json:"verify"`
	Limits  Limits   `json:"limits"`

	StartedMs    int64            `json:"started_ms"`
	EpochMs      int64            `json:"epoch_ms"`
	SettingsHash string           `json:"settings_hash"`
	CPUModel     string           `json:"cpu_model"`
	Images       map[string]Image `json:"images"`

	// Pinned: bidder and lab have cores of their own. Unmeasured: they do not,
	// and the run was allowed all the same; it is no measurement.
	Pinned      bool `json:"pinned"`
	Unmeasured  bool `json:"unmeasured,omitempty"`
	Interrupted bool `json:"interrupted,omitempty"`
	// Invalid are the reasons why the measurement does not count.
	Invalid []string `json:"invalid_reasons,omitempty"`
	// NotEnforced are the reasons of an unmeasured run.
	NotEnforced []string `json:"not_enforced,omitempty"`
	// Skipped is what the scenario asks and this stage does not do.
	Skipped []string `json:"skipped,omitempty"`
	Notes   []string `json:"notes,omitempty"`

	Exchange *exchange.Result `json:"exchange,omitempty"`
	Truth    *truth.Totals    `json:"truth,omitempty"`
	Env      Env              `json:"env"`
	Bidder   Bidder           `json:"bidder"`
	Ramp     *Ramp            `json:"ramp,omitempty"`
	Control  *Control         `json:"control,omitempty"` // of a scenario with control

	LogsSearched bool   `json:"logs_searched"`
	Leaks        []Leak `json:"leaks,omitempty"`
	Trace        string `json:"trace,omitempty"` // file of the flight recorder
}

// MaxShedShare is the largest share of shed requests that passes: of a step of
// a ramp (decision 011, interpretation 22) and of the measurement of steady
// (decision 011, 9).
const MaxShedShare = 0.01

// Thresholds of interference during the load, from programs that the checks
// before and after it do not see: both rules watch the processor time of lab for
// a request, which follows the machine and not the speed of another service.
// Both are provisional; they stand here because lab compare needs one of them.
const (
	// LabWindow is the part of a run of a constant load that is looked at on its
	// own: a window has at least this length.
	LabWindow = 30 * time.Second
	// MinLabWindows is the fewest windows that are judged: the median of two is
	// their mean and tells nothing about which of them was disturbed.
	MinLabWindows = 3
	// MaxLabWindowExcess: a window above the median of the windows of its run by
	// more than this makes the run invalid.
	MaxLabWindowExcess = 0.15
	// MaxLabSpread: if the largest of the runs of a comparison is above the
	// smallest by more than this, the comparison concludes nothing.
	MaxLabSpread = 0.10
)

// Limits of the scenario; nil means none.
type Limits struct {
	TimeoutShareMax    *float64 `json:"timeout_share_max,omitempty"`
	P99MsMax           *float64 `json:"p99_ms_max,omitempty"`
	LateAnswerShareMax *float64 `json:"late_answer_share_max,omitempty"`
	RecoverSMax        *float64 `json:"recover_s_max,omitempty"`
	// ShedShareMax bounds the shed requests of the measurement: MaxShedShare
	// in steady, no limit elsewhere (decision 011, 9).
	ShedShareMax *float64 `json:"shed_share_max,omitempty"`
	PauseSMax    *float64 `json:"pause_s_max,omitempty"`
}

// Image a service ran.
type Image struct {
	Ref string `json:"ref"`
	ID  string `json:"id"`
}

// Env is what the machine did during the run.
type Env struct {
	// SwapPages are pswpin and pswpout of the whole machine,
	// ContainerSwapPages those of the cgroups of bidder and lab.
	SwapPages          uint64            `json:"swap_pages"`
	ContainerSwapPages map[string]uint64 `json:"container_swap_pages,omitempty"`
	// ForeignShare is the time of the cores of bidder and lab taken by others,
	// of the whole time of these cores in the measurement.
	ForeignShare *float64 `json:"foreign_share,omitempty"`
	// LabBusyShare is the busiest window of the cores of lab.
	LabBusyShare *float64 `json:"lab_busy_share,omitempty"`
	// LabWindowsUs is the processor time of lab for a request, in microseconds,
	// in each window of the measurement. Only a run of a constant load has it;
	// records of an older lab do not.
	LabWindowsUs []float64 `json:"lab_cpu_us_windows,omitempty"`
	// Control calculation before and after the load, blocks a second.
	ControlBefore float64  `json:"control_before"`
	ControlAfter  float64  `json:"control_after"`
	ControlDiff   *float64 `json:"control_diff,omitempty"`
	// The same two by the median chunk. No verdict depends on them.
	ControlBeforeMedian float64            `json:"control_before_median"`
	ControlAfterMedian  float64            `json:"control_after_median"`
	Services            map[string]Service `json:"services,omitempty"`
}

// Service is what one container used.
type Service struct {
	// CPUSeconds is the processor time in the measurement; nil if it could not
	// be read.
	CPUSeconds  *float64 `json:"cpu_seconds,omitempty"`
	MemoryBytes int64    `json:"memory_bytes"`
	PeakBytes   int64    `json:"memory_peak_bytes,omitempty"` // since the start of the container
}

// Bidder is what the metrics of the bidder say of the measurement.
type Bidder struct {
	Requests   uint64  `json:"requests"`
	CPUSeconds float64 `json:"cpu_seconds"`
	// CPUUsPerRequest is nil if it could not be measured.
	CPUUsPerRequest *float64          `json:"cpu_us_per_request,omitempty"`
	Nobid           map[string]uint64 `json:"nobid,omitempty"` // by the reason
	ShedShare       *float64          `json:"shed_share,omitempty"`
}

// Ramp is the finding of load.shape step, with the share of shed requests that
// the exchange cannot see.
type Ramp struct {
	LastOKRPS   int    `json:"last_ok_rps"` // 0 if no step passed
	LastOKValid bool   `json:"last_ok_valid"`
	StoppedBy   string `json:"stopped_by,omitempty"` // bidder, generator or unclear
	StoppedRPS  int    `json:"stopped_rps,omitempty"`
	Steps       []Step `json:"steps"`
}

// Step of a ramp.
type Step struct {
	RPS       int      `json:"rps"`
	Verdict   string   `json:"verdict,omitempty"` // of the exchange
	ShedShare *float64 `json:"shed_share,omitempty"`
	LabBusy   *float64 `json:"lab_busy_share,omitempty"`
}

// Leak is how often something that must not be logged was found. The value
// itself is kept nowhere.
type Leak struct {
	Service string `json:"service"`
	Kind    string `json:"kind"`
	Count   int    `json:"count"`
}

// Read reads the record of the run of the folder runs.
func Read(runs, runID string) (*Record, error) {
	if runID == "" || runID != filepath.Base(runID) || runID == "." || runID == ".." {
		return nil, fmt.Errorf("%q is not the name of a run", runID)
	}
	data, err := os.ReadFile(filepath.Join(runs, runID, File))
	if err != nil {
		return nil, fmt.Errorf("read the record of run %s: %w", runID, err)
	}
	r := &Record{}
	if err := json.Unmarshal(data, r); err != nil {
		return nil, fmt.Errorf("record of run %s: %w", runID, err)
	}
	if r.Format == 0 {
		// An old record has a zero where nothing was read.
		for name, s := range r.Env.Services {
			if name != "bidder" && name != "lab" {
				s.CPUSeconds = nil
				r.Env.Services[name] = s
			}
		}
	}
	return r, nil
}

// Write puts the record into the folder of its run.
func Write(runs string, r *Record) error {
	return writeJSON(filepath.Join(runs, r.RunID, File), r)
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// Failure keeps the reason why the run could not be done.
func (r *Record) Failure(err error) {
	r.Invalid = append(r.Invalid, "прогон не состоялся: "+err.Error())
}

// Control is the work of the API during the load (TZ 7.3).
type Control struct {
	Edits *Edits `json:"edits,omitempty"`
	Pause *Pause `json:"pause,omitempty"`
	// CPUSeconds is the processor time of the whole lab run over WindowS, the
	// part of the load with edits; nil if it could not be read.
	CPUSeconds *float64 `json:"cpu_seconds,omitempty"`
	WindowS    float64  `json:"window_s,omitempty"`
}

// Edits are the changes of campaigns sent by their schedule.
type Edits struct {
	PerSecond int    `json:"per_second"`
	Scheduled uint64 `json:"scheduled"` // whose moment has come
	Done      uint64 `json:"done"`
	Failed    uint64 `json:"failed"`
	Lagged    uint64 `json:"lagged"`    // sent later than 5 ms after the moment
	Conflicts uint64 `json:"conflicts"` // 412, then sent again
	// The lag of an edit is from its moment to its sending, the wait for the
	// call about the same campaign before it included.
	LagP50Us int64 `json:"lag_p50_us"`
	LagP99Us int64 `json:"lag_p99_us"`
	MaxLagUs int64 `json:"max_lag_us"`
	// LaggedByWait are those of Lagged that would have kept the schedule without
	// that wait; MaxWaitUs is the longest of the waits.
	LaggedByWait uint64 `json:"lagged_by_wait"`
	MaxWaitUs    int64  `json:"max_wait_us"`
	P99Us        int64  `json:"p99_us"` // of the answers of control
	Error        string `json:"first_error,omitempty"`
}

// Pause is what was paused and what the exchange saw of it. All moments are of
// the clock of the computer, in microseconds.
type Pause struct {
	Asked int `json:"asked"` // control.pause.campaigns
	// Read: the bids of the paused campaigns were read from the exchange.
	Read       bool             `json:"read"`
	Campaigns  []PausedCampaign `json:"campaigns"`
	LastSentUs int64            `json:"last_sent_us"` // of any request
	LastBidUs  int64            `json:"last_bid_us"`  // of any campaign
	// InvalidSentUs is when the last request with an invalid answer was sent:
	// such an answer may hide a bid.
	InvalidSentUs int64 `json:"invalid_sent_us,omitempty"`
	// UnansweredAfter are the requests without an answer that were sent later
	// than the limit after the first pause. A bid in a lost answer is not seen;
	// the exchange did not get it, so no impression and no money follow it.
	UnansweredAfter int    `json:"unanswered_after,omitempty"`
	Error           string `json:"error,omitempty"`
}

// PausedCampaign is one of them.
type PausedCampaign struct {
	ID    uint32 `json:"id"`
	AckUs int64  `json:"ack_us"` // when the answer of the pause came; 0: none
	Error string `json:"error,omitempty"`
	// Bids in the answers to the requests sent before AckUs, up to the limit
	// after it and later.
	BidsBefore int `json:"bids_before"`
	BidsWithin int `json:"bids_within"`
	BidsAfter  int `json:"bids_after"`
	// LastBidUs is when the request of the last bid was sent; 0: no bid.
	LastBidUs int64 `json:"last_bid_us"`
	// LateBidID is the first bid after the limit.
	LateBidID string `json:"late_bid_id,omitempty"`
	// EditsAfter are the edits that control took after the pause.
	EditsAfter int `json:"edits_after"`
}
