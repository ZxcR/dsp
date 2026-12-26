package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/host"
	"dsp-lab/lab/internal/orch"
	"dsp-lab/lab/internal/record"
	"dsp-lab/lab/internal/runner"
	"dsp-lab/lab/internal/seed"
)

// Settings of the commands that run on the host.
const (
	runsSetting        = "DSP_LAB_RUNS_DIR"
	exchangeURLSetting = "DSP_LAB_EXCHANGE_URL"
	bidderAdminSetting = "DSP_LAB_BIDDER_ADMIN_URL"

	defaultRunsDir     = "runs"
	defaultExchangeURL = "http://127.0.0.1:19090"
	defaultBidderAdmin = "http://127.0.0.1:19091"
	// composeScript passes the secrets to docker compose itself: lab never
	// reads their file. lab run is started from the root of the repository.
	composeScript  = "deploy/compose/dc.sh"
	defaultProfile = "laptop"
)

// hostCommands run on the host and write into the folder of runs.
var hostCommands = map[string]func(context.Context, *cli, []string) (int, error){
	"seed": seedCommand, "run": runCommand, "ab": abCommand, "verify": verifyCommand, "report": reportCommand, "compare": compareCommand,
}

type cli struct {
	environ []string
	out     io.Writer
	log     *slog.Logger
	now     func() time.Time
}

// errUsage is a wrong command line.
var errUsage = errors.New("usage")

func (c *cli) runs() string { return cmp.Or(lookup(c.environ, runsSetting), defaultRunsDir) }

func (c *cli) printf(format string, args ...any) { _, _ = fmt.Fprintf(c.out, format, args...) }

func (c *cli) runner() (*runner.Runner, func()) {
	// No proxy of the environment: the admin addresses are local.
	// The edits of a run keep many connections to control.
	transport := &http.Transport{MaxIdleConnsPerHost: 64}
	r := &runner.Runner{
		API:     controlapi.New(c.environ, transport),
		Confine: host.Confine, CPUTime: host.ProcessCPU,
		Runs: c.runs(), ConfigDir: cmp.Or(lookup(c.environ, "DSP_CONFIG_DIR"), defaultConfigDir),
		Profile: cmp.Or(lookup(c.environ, "DSP_PROFILE"), defaultProfile), Environ: c.environ,
		Host: host.Host{FS: os.DirFS("/")},
		Control: func(ctx context.Context, cores []int) (host.Speed, error) {
			return host.Control(ctx, cores, c.now)
		},
		Now: c.now, HTTP: &http.Client{Transport: transport},
		Exchange: cmp.Or(lookup(c.environ, exchangeURLSetting), defaultExchangeURL),
		Bidder:   cmp.Or(lookup(c.environ, bidderAdminSetting), defaultBidderAdmin),
		Log:      c.log,
	}
	r.Orch = &orch.Compose{Script: composeScript, Run: orch.Exec, Dir: r.Runs}
	return r, transport.CloseIdleConnections
}

// list is a flag that may be repeated.
type list []string

func (l *list) String() string     { return strings.Join(*l, " ") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

// parse reads the flags; the first argument is the positional one if named.
func parse(f *flag.FlagSet, args []string, named string) (string, error) {
	f.SetOutput(io.Discard)
	positional := ""
	if named != "" {
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			return "", fmt.Errorf("%w: lab %s <%s> [flags]", errUsage, f.Name(), named)
		}
		positional, args = args[0], args[1:]
	}
	if err := f.Parse(args); err != nil {
		return "", fmt.Errorf("%w: %v", errUsage, err)
	}
	if f.NArg() > 0 {
		return "", fmt.Errorf("%w: unknown argument %q", errUsage, f.Arg(0))
	}
	return positional, nil
}

func runFlags(f *flag.FlagSet, o *runner.Options) {
	f.IntVar(&o.RPS, "rps", 0, "load.rps")
	f.StringVar(&o.Duration, "duration", "", "length of the measurement")
	f.Uint64Var(&o.Seed, "seed", 0, "seed of the traffic")
	f.Var((*list)(&o.Set), "set", "key=value, may be repeated")
	f.BoolVar(&o.AllowUnpinned, "allow-unpinned", false,
		"without cores of their own for bidder and lab: check the answers, only print the latency")
}

func (c *cli) summary(r *record.Record) bool {
	checks := record.Verify(r, "")
	for _, one := range checks {
		c.printf("%-12s %-12s %s\n", one.Name, one.Status, one.Detail)
	}
	c.printf("report: %s/%s/%s\n", c.runs(), r.RunID, record.ReportFile)
	return checks.Passed()
}

func seedCommand(ctx context.Context, c *cli, args []string) (int, error) {
	o := seed.Options{Profiles: -1, Environ: c.environ}
	f := flag.NewFlagSet("seed", flag.ContinueOnError)
	f.IntVar(&o.Campaigns, "campaigns", 0, "number of campaigns")
	f.IntVar(&o.Profiles, "profiles", -1, "number of user profiles")
	f.StringVar(&o.Scenario, "scenario", "", "scenario of the run")
	f.Uint64Var(&o.Seed, "seed", 0, "seed of the traffic")
	f.Var((*list)(&o.Sets), "set", "key=value, may be repeated")
	if _, err := parse(f, args, ""); err != nil {
		return exitUsage, err
	}
	var wrong error
	f.Visit(func(fl *flag.Flag) {
		if (fl.Name == "campaigns" && o.Campaigns <= 0) || (fl.Name == "profiles" && o.Profiles < 0) {
			wrong = fmt.Errorf("%w: --%s: want a number of records", errUsage, fl.Name)
		}
	})
	if wrong != nil {
		return exitUsage, wrong
	}
	r, done := c.runner()
	defer done()
	// A seed during a run would change its campaigns.
	unlock, err := r.Lock()
	if err != nil {
		return exitError, err
	}
	defer unlock()
	o.ConfigDir, o.Profile = r.ConfigDir, r.Profile
	result, err := seed.Run(ctx, o, r.API, c.now, c.log)
	if err != nil {
		return exitError, err
	}
	c.printf("кампаний: %d, записано новых и изменённых: %d, всего с доставкой в Kafka: %.1f с\n",
		len(result.Campaigns)+result.Off, result.Imported, result.Took.Seconds())
	return exitOK, nil
}

func runCommand(ctx context.Context, c *cli, args []string) (int, error) {
	var o runner.Options
	f := flag.NewFlagSet("run", flag.ContinueOnError)
	runFlags(f, &o)
	var err error
	if o.Scenario, err = parse(f, args, "scenario"); err != nil {
		return exitUsage, err
	}
	r, done := c.runner()
	defer done()
	unlock, err := r.Lock()
	if err != nil {
		return exitError, err
	}
	defer unlock()
	rec, err := r.Run(ctx, o)
	if rec == nil {
		return exitError, err
	}
	if !c.summary(rec) || err != nil {
		return exitError, err
	}
	return exitOK, nil
}

func abCommand(ctx context.Context, c *cli, args []string) (int, error) {
	var o runner.Options
	var values list
	f := flag.NewFlagSet("ab", flag.ContinueOnError)
	runFlags(f, &o)
	pairs := f.Int("pairs", 5, "number of pairs")
	f.Var(&values, "variant", "key=value, env.<service>.<NAME>=value or image.<service>=tag; may be repeated")
	var err error
	if o.Scenario, err = parse(f, args, "scenario"); err != nil {
		return exitUsage, err
	}
	variant, err := runner.ParseVariant(values)
	if err != nil {
		return exitUsage, err
	}
	r, done := c.runner()
	defer done()
	unlock, err := r.Lock()
	if err != nil {
		return exitError, err
	}
	defer unlock()
	result, err := r.AB(ctx, o, *pairs, variant)
	if result.Report != "" {
		c.printf("%s\nreport: %s\n", result.Compared.Markdown(), result.Report)
	}
	if err != nil || !result.OK() {
		return exitError, err
	}
	return exitOK, nil
}

func verifyCommand(_ context.Context, c *cli, args []string) (int, error) {
	f := flag.NewFlagSet("verify", flag.ContinueOnError)
	only := f.String("check", "", "one check")
	id, err := parse(f, args, "run_id")
	if err != nil {
		return exitUsage, err
	}
	rec, err := record.Read(c.runs(), id)
	if err != nil {
		return exitError, err
	}
	checks := record.Verify(rec, *only)
	for _, one := range checks {
		c.printf("%-12s %-12s %s\n", one.Name, one.Status, one.Detail)
	}
	if !checks.Passed() {
		return exitError, nil
	}
	return exitOK, nil
}

func reportCommand(_ context.Context, c *cli, args []string) (int, error) {
	id, err := parse(flag.NewFlagSet("report", flag.ContinueOnError), args, "run_id")
	if err != nil {
		return exitUsage, err
	}
	rec, err := record.Read(c.runs(), id)
	if errors.Is(err, fs.ErrNotExist) {
		return exitError, fmt.Errorf("there is no run %s", id)
	}
	if err != nil {
		return exitError, err
	}
	if _, err := record.Report(c.runs(), rec); err != nil {
		return exitError, err
	}
	c.summary(rec)
	return exitOK, nil
}

func compareCommand(_ context.Context, c *cli, args []string) (int, error) {
	f := flag.NewFlagSet("compare", flag.ContinueOnError)
	base := f.String("base", "", "run ids of the base, with commas")
	variant := f.String("variant", "", "run ids of the variant, in the order of the pairs")
	if _, err := parse(f, args, ""); err != nil {
		return exitUsage, err
	}
	var sides [2][]*record.Record
	for i, ids := range []string{*base, *variant} {
		if ids == "" {
			return exitUsage, fmt.Errorf("%w: lab compare --base <id,...> --variant <id,...>", errUsage)
		}
		for id := range strings.SplitSeq(ids, ",") {
			rec, err := record.Read(c.runs(), id)
			if err != nil {
				return exitError, err
			}
			sides[i] = append(sides[i], rec)
		}
	}
	compared, err := record.Compare(sides[0], sides[1])
	if err != nil {
		return exitError, err
	}
	c.printf("%s", compared.Markdown())
	if !compared.Concluded() {
		return exitError, nil
	}
	return exitOK, nil
}
