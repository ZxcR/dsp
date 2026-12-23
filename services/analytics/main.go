// Command analytics stores events and builds reports.
// At stage 0 it only serves the admin address. "migrate" applies the migrations
// of its database.
package main

import (
	"context"
	"log/slog"

	"dsp-lab/platform/config"
	"dsp-lab/platform/migrate/chmigrate"
	"dsp-lab/platform/obs"
	"dsp-lab/services/analytics/migrations"
)

func main() { obs.Main("analytics", migrate) }

func migrate(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	return chmigrate.Run(ctx, cfg.ClickHouse, cfg.Secrets.ClickHousePassword, migrations.Files, log)
}
