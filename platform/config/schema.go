// Package config loads the settings of a program: configs/default.yaml, then a
// profile, then DSP_<SECTION>_<KEY> environment variables. Unknown keys and
// missing keys are errors. No setting has a default value in Go code.
package config

// Config is the whole settings tree. Every program reads and checks all of it,
// so a typo is reported by whichever program starts first.
type Config struct {
	Lab       Lab       `yaml:"lab"`
	Bidder    Bidder    `yaml:"bidder"`
	Tracker   Tracker   `yaml:"tracker"`
	Budgeter  Program   `yaml:"budgeter"`
	Profiler  Program   `yaml:"profiler"`
	Analytics Analytics `yaml:"analytics"`
	Control   Control   `yaml:"control"`
	Billing   Billing   `yaml:"billing"`
	Trainer   Program   `yaml:"trainer"`

	// Sections shared by several services.
	Snapshot Snapshot `yaml:"snapshot"`
	Budget   Budget   `yaml:"budget"`
	Profile  Profile  `yaml:"profile"`
	Model    Model    `yaml:"model"`

	// Sections set by variables only.
	Files Files `yaml:"files"`
	Obs   Obs   `yaml:"obs"`

	// Sections that only profiles define. Their keys are not required: the code
	// that needs one checks it.
	Kafka    Kafka    `yaml:"kafka" optional:"true"`
	Seed     Seed     `yaml:"seed" optional:"true"`
	Goals    Goals    `yaml:"goals" optional:"true"`
	Replicas Replicas `yaml:"replicas" optional:"true"`

	// Storage connections. They are in no file either: each container gets the
	// address and the account of its own database, and the code that needs one
	// reports that it is not set.
	Postgres   Postgres   `yaml:"postgres" optional:"true"`
	ClickHouse ClickHouse `yaml:"clickhouse" optional:"true"`

	// Secrets come from environment variables only, never from files.
	Secrets Secrets `yaml:"-"`

	dir string `yaml:"-"` // where the files were read from
}

// Files is where programs exchange files (platform/blob).
type Files struct {
	Dir string `yaml:"dir" from:"env"` // root of the store; empty means not set
}

// Obs is the observability section.
type Obs struct {
	PyroscopeURL string `yaml:"pyroscope_url" from:"env"` // empty means no profiles are sent
}

// Program holds the settings every program section accepts.
type Program struct {
	AdminAddr string `yaml:"admin_addr"`
}

// Lab is set by "lab run" through the environment.
type Lab struct {
	Program   `yaml:",inline"`
	RunID     string `yaml:"run_id"`
	TimeScale int64  `yaml:"time_scale"`
	EpochMS   int64  `yaml:"epoch_ms"`
	StartedMS int64  `yaml:"started_ms"`
}

// Bidder is the bidder section.
type Bidder struct {
	Program            `yaml:",inline"`
	HTTPAddr           string  `yaml:"http_addr"`
	TmaxDefaultMS      int     `yaml:"tmax_default_ms"`
	NetworkReserveMS   int     `yaml:"network_reserve_ms"`
	SafetyReserveMS    int     `yaml:"safety_reserve_ms"`
	MinEngineMS        int     `yaml:"min_engine_ms"`
	QueueLimitMS       int     `yaml:"queue_limit_ms"`
	MaxInflightPerCPU  int     `yaml:"max_inflight_per_cpu"`
	MaxImps            int     `yaml:"max_imps"`
	MaxCandidates      int     `yaml:"max_candidates"`
	TopK               int     `yaml:"top_k"`
	ExploreShare       float64 `yaml:"explore_share"`
	GlobalMaxBidMicros int64   `yaml:"global_max_bid_micros"`
	NobidSampleShare   float64 `yaml:"nobid_sample_share"`
	BidLogQueue        int     `yaml:"bid_log_queue"`
	DrainS             int     `yaml:"drain_s"`

	// Set by variables only.
	EventURL        string  `yaml:"event_url" from:"env"` // start of the links of tracker
	DebugDelayMS    int     `yaml:"debug_delay_ms" from:"env"`
	DebugDelayShare float64 `yaml:"debug_delay_share" from:"env"` // 0 to 1
}

// Tracker is the tracker section.
type Tracker struct {
	Program           `yaml:",inline"`
	KafkaAckTimeoutMS int   `yaml:"kafka_ack_timeout_ms"`
	HeartbeatMS       int   `yaml:"heartbeat_ms"`
	SpoolMaxBytes     int64 `yaml:"spool_max_bytes"`
	TokenMaxAgeH      int   `yaml:"token_max_age_h"`
}

// Analytics is the analytics section.
type Analytics struct {
	Program      `yaml:",inline"`
	BatchRows    int `yaml:"batch_rows"`
	BatchMS      int `yaml:"batch_ms"`
	ArchiveRollS int `yaml:"archive_roll_s"`
}

// Control is the control section.
type Control struct {
	Program        `yaml:",inline"`
	HTTPAddr       string `yaml:"http_addr"`
	GRPCAddr       string `yaml:"grpc_addr"`        // ControlAdmin, for lab; not for the public
	MaxBodyBytes   int64  `yaml:"max_body_bytes"`   // of a JSON request
	MaxUploadBytes int64  `yaml:"max_upload_bytes"` // of a list of users
	PageSize       int    `yaml:"page_size"`        // campaigns in one answer of the list
	ImportBatch    int    `yaml:"import_batch"`     // campaigns of one transaction of ImportCampaigns
	DrainS         int    `yaml:"drain_s"`          // time of the requests in work after SIGTERM
}

// Billing is the billing section.
type Billing struct {
	Program            `yaml:",inline"`
	MismatchAlertShare float64 `yaml:"mismatch_alert_share"`
}

// Snapshot is shared by control and bidder.
type Snapshot struct {
	FullIntervalS    int `yaml:"full_interval_s"`
	RebuildIntervalS int `yaml:"rebuild_interval_s"`
	HeartbeatMS      int `yaml:"heartbeat_ms"`
	MaxAgeS          int `yaml:"max_age_s"`
}

// Budget is shared by budgeter and bidder.
type Budget struct {
	SyncTickMS         int       `yaml:"sync_tick_ms"`
	SyncBeforeExpiryMS int       `yaml:"sync_before_expiry_ms"`
	SyncNewPerTick     int       `yaml:"sync_new_per_tick"`
	LeaseTTLMS         int       `yaml:"lease_ttl_ms"`
	LeaseTTLIdleMS     int       `yaml:"lease_ttl_idle_ms"`
	LeaseSafetyMS      int       `yaml:"lease_safety_ms"`
	LeaseTargetS       int       `yaml:"lease_target_s"`
	LeaseHeadroom      float64   `yaml:"lease_headroom"`
	BidExpS            int       `yaml:"bid_exp_s"`
	OpenWindowS        int       `yaml:"open_window_s"`
	SeenTTLS           int       `yaml:"seen_ttl_s"`
	TrackerLostS       int       `yaml:"tracker_lost_s"`
	PacingIntervalS    int       `yaml:"pacing_interval_s"`
	PacingStep         float64   `yaml:"pacing_step"`
	ReconcileIntervalS int       `yaml:"reconcile_interval_s"`
	DayCurve           []float64 `yaml:"day_curve"`
}

// Profile is shared by profiler and bidder.
type Profile struct {
	Store           string  `yaml:"store"`
	TimeoutMS       int     `yaml:"timeout_ms"`
	TTLDays         int     `yaml:"ttl_days"`
	MaxSegments     int     `yaml:"max_segments"`
	BreakerErrors   float64 `yaml:"breaker_errors"`
	BreakerWindowMS int     `yaml:"breaker_window_ms"`
	BreakerOpenMS   int     `yaml:"breaker_open_ms"`
}

// Model is shared by trainer and bidder.
type Model struct {
	Bits        int  `yaml:"bits"`
	MaxAgeS     int  `yaml:"max_age_s"`
	FTRL        FTRL `yaml:"ftrl"`
	ShadingGrid int  `yaml:"shading_grid"`
}

// FTRL holds the optimizer parameters.
type FTRL struct {
	Alpha float64 `yaml:"alpha"`
	Beta  float64 `yaml:"beta"`
	L1    float64 `yaml:"l1"`
	L2    float64 `yaml:"l2"`
}

// Kafka holds the cluster address and the topic sizing. Brokers and Replication
// are in no file and come from DSP_KAFKA_BROKERS and DSP_KAFKA_REPLICATION; the
// code that needs them reports that they are not set.
type Kafka struct {
	Brokers        string     `yaml:"brokers"`     // "host:port,host:port"
	Replication    int        `yaml:"replication"` // copies of each partition
	Partitions     Partitions `yaml:"partitions"`
	RetentionBytes int64      `yaml:"retention_bytes"`
}

// Partitions lists every topic, so an unknown topic name is an unknown key.
type Partitions struct {
	Events          int `yaml:"events"`
	Bids            int `yaml:"bids"`
	RequestsSample  int `yaml:"requests.sample"`
	CampaignUpdates int `yaml:"campaign.updates"`
	AccountUpdates  int `yaml:"account.updates"`
}

// Postgres is how a service reaches its database: DSP_POSTGRES_ADDR, _USER and
// _DATABASE. The password is in Secrets.
type Postgres struct {
	Addr     string `yaml:"addr"` // "host:port"
	User     string `yaml:"user"`
	Database string `yaml:"database"`
}

// ClickHouse is the same for ClickHouse: DSP_CLICKHOUSE_ADDR (native protocol),
// _USER and _DATABASE.
type ClickHouse struct {
	Addr     string `yaml:"addr"` // "host:port"
	User     string `yaml:"user"`
	Database string `yaml:"database"`
}

// Seed sizes the data "lab seed" creates.
type Seed struct {
	Advertisers int `yaml:"advertisers"`
	Campaigns   int `yaml:"campaigns"`
	Profiles    int `yaml:"profiles"`
}

// Goals are the speed targets of a profile.
type Goals struct {
	RPSAfterStage5      int `yaml:"rps_after_stage_5"`
	RPSAfterExperiments int `yaml:"rps_after_experiments"`
	RPSFirst            int `yaml:"rps_first"`
	RPSTarget           int `yaml:"rps_target"`
	RPSStretch          int `yaml:"rps_stretch"`
}

// Replicas is the number of instances of each service in the cluster.
type Replicas struct {
	Bidder    int `yaml:"bidder"`
	Tracker   int `yaml:"tracker"`
	Budgeter  int `yaml:"budgeter"`
	Profiler  int `yaml:"profiler"`
	Analytics int `yaml:"analytics"`
	Control   int `yaml:"control"`
	Billing   int `yaml:"billing"`
	Trainer   int `yaml:"trainer"`
}

// AdminAddr returns the address of the admin server of a program. A program
// without its own admin_addr uses bidder.admin_addr: default.yaml sets only
// that one, and every program runs in its own container.
func (c *Config) AdminAddr(program string) string {
	own := map[string]string{
		"lab":       c.Lab.AdminAddr,
		"bidder":    c.Bidder.AdminAddr,
		"tracker":   c.Tracker.AdminAddr,
		"budgeter":  c.Budgeter.AdminAddr,
		"profiler":  c.Profiler.AdminAddr,
		"analytics": c.Analytics.AdminAddr,
		"control":   c.Control.AdminAddr,
		"billing":   c.Billing.AdminAddr,
		"trainer":   c.Trainer.AdminAddr,
	}[program]
	if own != "" {
		return own
	}
	return c.Bidder.AdminAddr
}
