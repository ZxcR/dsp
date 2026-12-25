// Command lab is the load and verification laboratory of the DSP.
// It serves the admin address and has these subcommands:
//
//	lab              serve the admin address
//	lab exchange     serve the admin address and the control of the exchange
//	                 simulator (POST /run, see lab/internal/exchange); needs
//	                 the settings of lab seed and of lab migrate; the bidder is
//	                 at DSP_LAB_BIDDER_URL; its profiles, with the run_id of the
//	                 run, go to DSP_OBS_PYROSCOPE_URL if it is set
//	lab migrate      apply the migrations of the ClickHouse database truth
//	lab healthcheck  ask /readyz of the running server, exit 0 or 1
//	lab seed         write the campaign snapshot: [--campaigns N] [--profiles M]
//	                 [--scenario S] [--seed N] [--set key=value]; settings from
//	                 DSP_CONFIG_DIR and DSP_PROFILE, files to DSP_LAB_FILES_DIR
//
// On the host, from the root of the repository (TZ 7.3 and 7.5):
//
//	lab run <scenario> [--rps N] [--duration D] [--seed N] [--set key=value]
//	                   [--allow-unpinned]
//	lab ab <scenario>  [--pairs 5] [--variant key=value] and the flags of run
//	lab verify <run_id> [--check name]
//	lab report <run_id>
//	lab compare --base <id,...> --variant <id,...>
//
// They keep the runs in DSP_LAB_RUNS_DIR (runs), call lab exchange at
// DSP_LAB_EXCHANGE_URL and the admin address of the bidder at
// DSP_LAB_BIDDER_ADMIN_URL, and restart services with deploy/compose/dc.sh.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"dsp-lab/lab/internal/admin"
	"dsp-lab/lab/internal/chmigrate"
	"dsp-lab/lab/internal/exchange"
	"dsp-lab/lab/internal/profiles"
	"dsp-lab/lab/internal/seed"
	"dsp-lab/lab/internal/settings"
	"dsp-lab/lab/internal/truth"
	"dsp-lab/lab/migrations"
)

const (
	envPrefix   = "DSP_LAB_"
	defaultAddr = ":9090"

	filesDirSetting  = "DSP_LAB_FILES_DIR"
	defaultConfigDir = "configs"
	bidderURLSetting = "DSP_LAB_BIDDER_URL"
	defaultBidderURL = "http://bidder:8080"
	// pyroscopeSetting is where lab exchange sends its profiles; empty: nowhere.
	pyroscopeSetting = "DSP_OBS_PYROSCOPE_URL"

	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

// knownEnv is every DSP_LAB_ variable: the address, which replaces defaultAddr,
// the connection of lab migrate and the keys of the lab section of
// configs/default.yaml. Variables of other sections are not checked.
var knownEnv = append([]string{
	admin.AddrSetting,
	"DSP_LAB_RUN_ID",
	"DSP_LAB_TIME_SCALE",
	"DSP_LAB_EPOCH_MS",
	"DSP_LAB_STARTED_MS",
	filesDirSetting,
	bidderURLSetting,
	runsSetting,
	exchangeURLSetting,
	bidderAdminSetting,
}, chmigrate.Settings...)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal kills the process

	code := run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run is the whole program. It works until it is done or ctx is canceled and
// returns the exit code.
func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	var sizes seed.Options
	hostCommand := hostCommands[command]
	switch {
	case hostCommand != nil:
	case command == "seed":
		var err error
		if sizes, err = seedFlags(args[1:]); err != nil {
			_, _ = fmt.Fprintf(stderr, "lab seed: %v\n", err)
			return exitUsage
		}
	case len(args) > 1 ||
		(len(args) == 1 && command != "migrate" && command != "healthcheck" && command != "exchange"):
		_, _ = fmt.Fprintf(stderr,
			"lab: unknown argument %q: want nothing, exchange, migrate, healthcheck, seed, run, ab, verify, report or compare\n",
			args[len(args)-1])
		return exitUsage
	}
	if command == "healthcheck" {
		// Compose runs it every few seconds, so it prints only a failure.
		if err := admin.Check(ctx, adminAddr(environ)); err != nil {
			_, _ = fmt.Fprintf(stderr, "lab: unhealthy: %v\n", err)
			return exitError
		}
		return exitOK
	}
	log := slog.New(slog.NewJSONHandler(stdout, nil)).With("service", admin.Service, "version", admin.BuildVersion())
	err := checkEnv(environ)
	if err == nil && hostCommand != nil {
		// Their output is for a person; the log goes beside it.
		log = slog.New(slog.NewTextHandler(stderr, nil))
		code, err := hostCommand(ctx, &cli{environ: environ, out: stdout, log: log, now: time.Now}, args[1:])
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "lab %s: %v\n", command, err)
		}
		return code
	}
	switch {
	case err != nil:
	case command == "migrate":
		err = migrate(ctx, environ, log)
	case command == "seed":
		sizes.Environ, sizes.NowMs = environ, time.Now().UnixMilli()
		sizes.ConfigDir = cmp.Or(lookup(environ, "DSP_CONFIG_DIR"), defaultConfigDir)
		sizes.Profile = lookup(environ, "DSP_PROFILE")
		sizes.FilesDir = lookup(environ, filesDirSetting)
		err = seed.Run(sizes, log)
	case command == "exchange":
		err = serveExchange(ctx, environ, log)
	default:
		err = admin.Run(ctx, adminAddr(environ), log)
	}
	if err != nil {
		log.Error("program failed", "error", err.Error())
		return exitError
	}
	return exitOK
}

func migrate(ctx context.Context, environ []string, log *slog.Logger) error {
	cfg, err := chmigrate.ConfigFrom(environ)
	if err != nil {
		return err
	}
	return chmigrate.Run(ctx, cfg, migrations.Files, log, time.Now)
}

// serveExchange is lab exchange. A signal stops the sending of a run at once;
// its rows are written before the return.
func serveExchange(ctx context.Context, environ []string, log *slog.Logger) error {
	cfg, err := chmigrate.ConfigFrom(environ)
	if err != nil {
		return err
	}
	files, err := settings.Load(cmp.Or(lookup(environ, "DSP_CONFIG_DIR"), defaultConfigDir),
		lookup(environ, "DSP_PROFILE"), environ)
	if err != nil {
		return err
	}
	store, err := truth.Open(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	sender := profiles.Start(lookup(environ, pyroscopeSetting), admin.BuildVersion(),
		lookup(environ, "DSP_LAB_RUN_ID"), log, time.Now)
	defer sender.Close()
	metrics := exchange.NewMetrics()
	manager := exchange.NewManager(ctx, exchange.Config{
		OnRun: sender.Run,
		Files: files, Store: store, Log: log, Now: time.Now, Metrics: metrics,
		Target: cmp.Or(lookup(environ, bidderURLSetting), defaultBidderURL),
	})
	defer manager.Close()
	return admin.Run(ctx, adminAddr(environ), log,
		admin.Extension{Metrics: metrics.Register, Routes: manager.Routes})
}

// checkEnv rejects unknown DSP_LAB_ variables. The error names them and never
// quotes a value.
func checkEnv(environ []string) error {
	var unknown []string
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, envPrefix) && !slices.Contains(knownEnv, name) {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	slices.Sort(unknown)
	return fmt.Errorf("unknown settings: %s", strings.Join(unknown, ", "))
}

// seedFlags reads the flags of lab seed. A number that is not given is taken
// from the profile.
func seedFlags(args []string) (seed.Options, error) {
	o := seed.Options{Profiles: -1}
	f := flag.NewFlagSet("seed", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.IntVar(&o.Campaigns, "campaigns", 0, "number of campaigns")
	f.IntVar(&o.Profiles, "profiles", -1, "number of user profiles")
	f.StringVar(&o.Scenario, "scenario", "", "scenario of the run")
	f.Uint64Var(&o.Seed, "seed", 0, "seed of the traffic")
	f.Var((*list)(&o.Sets), "set", "key=value, may be repeated")
	if err := f.Parse(args); err != nil {
		return o, err
	}
	if f.NArg() > 0 {
		return o, fmt.Errorf("unknown argument %q", f.Arg(0))
	}
	var wrong error
	f.Visit(func(fl *flag.Flag) {
		if (fl.Name == "campaigns" && o.Campaigns <= 0) || (fl.Name == "profiles" && o.Profiles < 0) {
			wrong = errors.New("--" + fl.Name + ": want a number of records")
		}
	})
	return o, wrong
}

func adminAddr(environ []string) string {
	return cmp.Or(lookup(environ, admin.AddrSetting), defaultAddr)
}

func lookup(environ []string, setting string) string {
	value := ""
	for _, entry := range environ {
		if name, v, _ := strings.Cut(entry, "="); name == setting {
			value = v
		}
	}
	return value
}
