// Command control serves the campaign API and publishes snapshots. "migrate"
// applies the migrations of its database, "key" makes and revokes the keys of
// advertisers.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/pgmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/services/control/internal/service"
	"dsp-lab/services/control/migrations"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "key" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		code := service.Command(ctx, os.Args[2:], os.Environ(), os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	}
	obs.MainWith("control", service.Work(time.Now), migrate)
}

func migrate(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	return pgmigrate.Run(ctx, cfg.Postgres, cfg.Secrets.PostgresPassword, migrations.Files, log)
}
