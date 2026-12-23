// Package migrate is what the migration runners of PostgreSQL (pgmigrate) and
// ClickHouse (chmigrate) share: reading NNNN_name.sql files and comparing them
// with the journal of a database. A service applies only its own files, built
// into its binary.
package migrate

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// File is one migration file.
type File struct {
	Version  int
	Name     string // file name
	Checksum string // sha256 of the file bytes
	SQL      string
}

// Record is what the journal of a database says about one applied migration.
type Record struct {
	Version  int
	Name     string
	Checksum string
}

var fileName = regexp.MustCompile(`^([0-9]{4})_[a-z0-9_]+\.sql$`)

// Load reads every .sql file of the root of files, ordered by number. Numbers
// must be 1, 2, 3 and so on without repeats or holes.
func Load(files fs.FS) ([]File, error) {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return nil, fmt.Errorf("list migrations: %w", err)
	}
	if len(names) == 0 {
		return nil, errors.New("no migrations")
	}
	all := make([]File, 0, len(names))
	for _, name := range names {
		match := fileName.FindStringSubmatch(name)
		if match == nil {
			return nil, fmt.Errorf("migration %s: the name must look like 0001_name.sql", name)
		}
		version, err := strconv.Atoi(match[1])
		if err != nil {
			return nil, fmt.Errorf("migration %s: %w", name, err)
		}
		body, err := fs.ReadFile(files, name)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", name, err)
		}
		sum := sha256.Sum256(body)
		all = append(all, File{version, name, hex.EncodeToString(sum[:]), string(body)})
	}
	slices.SortStableFunc(all, func(a, b File) int { return a.Version - b.Version })
	for i, f := range all {
		switch want := i + 1; {
		case f.Version == want:
		case i > 0 && f.Version == all[i-1].Version:
			return nil, fmt.Errorf("migrations %s and %s have the same number", all[i-1].Name, f.Name)
		default:
			return nil, fmt.Errorf("migration number %04d is missing before %s", want, f.Name)
		}
	}
	return all, nil
}

// Plan compares the journal with the files of Load. It returns the files still
// to apply and the names of applied migrations that are newer than every file:
// those mean that an older version of the program runs, which is not an error.
func Plan(all []File, records []Record) (pending []File, newer []string, err error) {
	records = slices.Clone(records)
	slices.SortStableFunc(records, func(a, b Record) int { return a.Version - b.Version })
	applied := map[int]bool{}
	for _, r := range records {
		if applied[r.Version] {
			return nil, nil, fmt.Errorf("the journal has two different records of number %04d", r.Version)
		}
		applied[r.Version] = true
		if r.Version > len(all) {
			newer = append(newer, r.Name)
			continue
		}
		f := all[r.Version-1] // Load checked that the numbers are 1..n
		if f.Name != r.Name {
			return nil, nil, fmt.Errorf("migration %s was applied, but the program has %s under this number; "+
				"nothing was executed", r.Name, f.Name)
		}
		if f.Checksum != r.Checksum {
			return nil, nil, fmt.Errorf("migration %s was changed after it had been applied: "+
				"restore the file and put the change into a new migration; nothing was executed", f.Name)
		}
	}
	done := 0
	for done < len(all) && applied[all[done].Version] {
		done++
	}
	pending = all[done:]
	for _, f := range pending {
		if applied[f.Version] {
			return nil, nil, fmt.Errorf("migration %s is not applied, but the later %s is; nothing was executed",
				pending[0].Name, f.Name)
		}
	}
	if len(newer) > 0 && len(pending) > 0 {
		return nil, nil, fmt.Errorf("migration %s is not applied, but the later %s is; nothing was executed",
			pending[0].Name, newer[0])
	}
	return pending, newer, nil
}

// Redact removes secret from the text of err and keeps errors.Is working.
func Redact(err error, secret string) error {
	if err == nil || secret == "" || !strings.Contains(err.Error(), secret) {
		return err
	}
	return redacted{strings.ReplaceAll(err.Error(), secret, "[hidden]"), err}
}

type redacted struct {
	text string
	err  error
}

func (e redacted) Error() string { return e.text }
func (e redacted) Unwrap() error { return e.err }
