// Command lab is the load and verification laboratory of the DSP.
// At stage 0 it serves the admin address and has two subcommands:
//
//	lab              serve the admin address
//	lab migrate      apply the migrations of the ClickHouse database truth
//	lab healthcheck  ask /readyz of the running server, exit 0 or 1
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"dsp-lab/lab/internal/admin"
	"dsp-lab/lab/internal/chmigrate"
	"dsp-lab/lab/migrations"
)

const (
	envPrefix   = "DSP_LAB_"
	defaultAddr = ":9090"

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
	if len(args) > 1 || (len(args) == 1 && command != "migrate" && command != "healthcheck") {
		_, _ = fmt.Fprintf(stderr, "lab: unknown argument %q: want nothing, migrate or healthcheck\n", args[len(args)-1])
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
	switch {
	case err != nil:
	case command == "migrate":
		err = migrate(ctx, environ, log)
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
	return chmigrate.Run(ctx, cfg, migrations.Files, log)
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

func adminAddr(environ []string) string {
	addr := ""
	for _, entry := range environ {
		if name, value, _ := strings.Cut(entry, "="); name == admin.AddrSetting {
			addr = value
		}
	}
	if addr == "" {
		return defaultAddr
	}
	return addr
}
