// Command lab is the load and verification laboratory of the DSP.
// At stage 0 it only serves the admin address.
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
)

const (
	envPrefix   = "DSP_LAB_"
	defaultAddr = ":9090"

	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

// knownEnv is every DSP_LAB_ variable: the address, which replaces defaultAddr,
// and the keys of the lab section of configs/default.yaml. Variables of other
// sections are not checked.
var knownEnv = []string{
	admin.AddrSetting,
	"DSP_LAB_RUN_ID",
	"DSP_LAB_TIME_SCALE",
	"DSP_LAB_EPOCH_MS",
	"DSP_LAB_STARTED_MS",
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal kills the process

	code := run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run is the whole program. It serves until ctx is canceled and returns the exit
// code.
func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		_, _ = fmt.Fprintf(stderr, "lab: unknown argument %q: lab takes no arguments yet, subcommands appear at stage 1\n", args[0])
		return exitUsage
	}
	log := slog.New(slog.NewJSONHandler(stdout, nil)).With("service", admin.Service, "version", admin.BuildVersion())
	err := checkEnv(environ)
	if err == nil {
		err = admin.Run(ctx, adminAddr(environ), log)
	}
	if err != nil {
		log.Error("program failed", "error", err.Error())
		return exitError
	}
	return exitOK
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
