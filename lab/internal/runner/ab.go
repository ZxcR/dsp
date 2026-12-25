package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"dsp-lab/lab/internal/record"
)

// ABResult are the runs of lab ab.
type ABResult struct {
	Base, Variant []*record.Record // by pairs
	Compared      record.Compared
	Report        string // the file of the comparison
}

// Failed: a run of the pairs is invalid or did not pass its checks.
func (a ABResult) Failed() bool {
	for _, list := range [][]*record.Record{a.Base, a.Variant} {
		for _, r := range list {
			if !record.Verify(r, "").Passed() {
				return true
			}
		}
	}
	return false
}

// OK: every run passed and the comparison concluded, as for lab compare.
func (a ABResult) OK() bool { return !a.Failed() && a.Compared.Concluded() }

// AB alternates the base and the variant: the odd pairs run the base first, the
// even ones the variant first. Both runs of a pair have one seed, each pair its
// own. o.Variant is ignored, variant is used. The caller holds Lock.
func (r *Runner) AB(ctx context.Context, o Options, pairs int, variant Variant) (ABResult, error) {
	var out ABResult
	if pairs < 1 {
		return out, errors.New("want at least one pair")
	}
	// Both kinds are checked before the first run.
	base := o
	base.Variant = Variant{}
	with := o
	with.Variant = variant
	// Without a variant the base runs against the base (TZ 12).
	with.second = true
	p, err := r.prepare(base)
	if err != nil {
		return out, err
	}
	if _, err := r.prepare(with); err != nil {
		return out, fmt.Errorf("variant: %w", err)
	}
	if err := r.images(ctx, variant); err != nil {
		return out, err
	}
	seed := p.seed
	var failed error
	for i := range pairs {
		kinds := []Options{base, with}
		if i%2 == 1 {
			kinds = []Options{with, base}
		}
		var pair [2]*record.Record // base, variant
		for _, kind := range kinds {
			if failed = ctx.Err(); failed != nil {
				break
			}
			kind.Seed = seed + uint64(i)
			rec, err := r.Run(ctx, kind)
			if rec != nil {
				if kind.second {
					pair[1] = rec
				} else {
					pair[0] = rec
				}
			}
			if failed = errors.Join(err, ctx.Err()); failed != nil {
				break
			}
		}
		if pair[0] != nil && pair[1] != nil {
			out.Base, out.Variant = append(out.Base, pair[0]), append(out.Variant, pair[1])
		}
		if failed != nil {
			break
		}
	}
	if len(out.Base) == 0 {
		return out, errors.Join(failed, errors.New("no pair was done"))
	}
	if out.Compared, err = record.Compare(out.Base, out.Variant); err != nil {
		return out, errors.Join(failed, err)
	}
	out.Report = filepath.Join(r.Runs, "ab-"+out.Base[0].RunID+".md")
	text := fmt.Sprintf("# Сравнение: %s\n\nСценарий %s, вариант: %v\n\n%s",
		out.Base[0].RunID, o.Scenario, variant.Names, out.Compared.Markdown())
	if err := os.WriteFile(out.Report, []byte(text), 0o644); err != nil {
		return out, errors.Join(failed, err)
	}
	return out, failed
}
