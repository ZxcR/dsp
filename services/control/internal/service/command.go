package service

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"time"

	"dsp-lab/platform/config"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/keys"
)

const commandTimeout = 30 * time.Second

const usage = `usage:
  control key create --advertiser N    print a new key of the advertiser, once
  control key revoke --id N            revoke one key
  control key revoke --advertiser N    revoke all keys of the advertiser
`

// Command runs "control key ..." and returns the exit code. The new key is the
// only thing it writes to stdout.
func Command(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	var action string
	if len(args) > 0 {
		action = args[0]
	}
	flags := flag.NewFlagSet("key", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	advertiser := flags.Int("advertiser", 0, "")
	var id *int
	if action == "revoke" {
		id = flags.Int("id", 0, "")
	}
	wrong := (action != "create" && action != "revoke") || flags.Parse(args[1:]) != nil || flags.NArg() > 0
	if !wrong {
		n := *advertiser
		if id != nil && *id != 0 {
			wrong = n != 0 // one of the two
			n = *id
		}
		wrong = wrong || n < 1 || n > math.MaxInt32
	}
	if wrong {
		_, _ = io.WriteString(stderr, usage)
		return 2
	}

	if err := command(ctx, action, int32(*advertiser), id, environ, stdout, stderr); err != nil {
		_, _ = fmt.Fprintln(stderr, "control:", err)
		return 1
	}
	return 0
}

func command(ctx context.Context, action string, advertiser int32, id *int, environ []string,
	stdout, stderr io.Writer,
) error {
	cfg, err := config.Load(environ)
	if err != nil {
		return fmt.Errorf("load settings: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	pool, err := db.Open(ctx, cfg.Postgres, cfg.Secrets.PostgresPassword)
	if err != nil {
		return err
	}
	defer pool.Close()
	// The text of an error of the database may quote what was sent to it.
	failed := func(err error) error {
		if errors.Is(err, keys.ErrNoAdvertiser) || errors.Is(err, keys.ErrUnknown) {
			return err
		}
		return fmt.Errorf("key %s: %s", action, db.Cause(err))
	}

	if action == "create" {
		key, number, err := keys.Create(ctx, pool, advertiser)
		if err != nil {
			return failed(err)
		}
		_, _ = fmt.Fprintf(stderr, "key %d of advertiser %d, shown only now:\n", number, advertiser)
		if _, err := fmt.Fprintln(stdout, key); err != nil {
			return fmt.Errorf("the key was not printed, revoke it with --id %d: %w", number, err)
		}
		return nil
	}
	if advertiser != 0 {
		err = keys.RevokeAdvertiser(ctx, pool, advertiser)
	} else {
		err = keys.Revoke(ctx, pool, int32(*id))
	}
	if err != nil {
		return failed(err)
	}
	_, _ = fmt.Fprintln(stderr, "revoked")
	return nil
}
