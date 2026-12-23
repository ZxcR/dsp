// Command billing keeps advertiser money.
// At stage 0 it only serves the admin address. "migrate" applies the migrations
// of its database.
package main

import (
	"context"
	"log/slog"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/pgmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/services/billing/migrations"
)

func main() { obs.Main("billing", migrate) }

func migrate(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	return pgmigrate.Run(ctx, cfg.Postgres, cfg.Secrets.PostgresPassword, migrations.Files, log)
}
