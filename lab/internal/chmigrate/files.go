package chmigrate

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

// migration is one NNNN_name.sql file.
type migration struct {
	version    uint32
	name       string // file name
	checksum   string // sha256 of the file bytes
	statements []string
}

var fileName = regexp.MustCompile(`^([0-9]{4})_[a-z0-9_]+\.sql$`)

// load reads every .sql file of the root of files, ordered by number. Numbers
// must be 1, 2, 3 and so on without repeats or holes.
func load(files fs.FS) ([]migration, error) {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return nil, fmt.Errorf("list migrations: %w", err)
	}
	var all []migration
	for _, name := range names {
		match := fileName.FindStringSubmatch(name)
		if match == nil {
			return nil, fmt.Errorf("migration %s: the name must look like 0001_name.sql", name)
		}
		version, err := strconv.ParseUint(match[1], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("migration %s: %w", name, err)
		}
		body, err := fs.ReadFile(files, name)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", name, err)
		}
		statements, err := split(string(body))
		if err != nil {
			return nil, fmt.Errorf("migration %s: %w", name, err)
		}
		if len(statements) == 0 {
			return nil, fmt.Errorf("migration %s: no statements", name)
		}
		sum := sha256.Sum256(body)
		all = append(all, migration{uint32(version), name, hex.EncodeToString(sum[:]), statements})
	}
	if len(all) == 0 {
		return nil, errors.New("no migrations")
	}
	slices.SortFunc(all, func(a, b migration) int { return int(a.version) - int(b.version) })
	for i, m := range all {
		switch want := uint32(i + 1); {
		case m.version == want:
		case i > 0 && m.version == all[i-1].version:
			return nil, fmt.Errorf("migrations %s and %s have the same number", all[i-1].name, m.name)
		default:
			return nil, fmt.Errorf("migration number %04d is missing before %s", want, m.name)
		}
	}
	return all, nil
}

// split cuts a file into statements at the semicolons that are outside of
// comments and quotes. A part that holds only comments is dropped. Heredocs are
// refused rather than cut wrongly.
func split(sql string) ([]string, error) {
	var (
		statements []string
		start      int
		hasCode    bool
	)
	cut := func(end int) {
		if hasCode {
			statements = append(statements, strings.TrimSpace(sql[start:end]))
		}
		hasCode = false
	}
	for i := 0; i < len(sql); i++ {
		rest := sql[i:]
		switch c := sql[i]; {
		case strings.HasPrefix(rest, "--"), strings.HasPrefix(rest, "# "), strings.HasPrefix(rest, "#!"):
			if n := strings.IndexByte(rest, '\n'); n >= 0 {
				i += n
			} else {
				i = len(sql)
			}
		case strings.HasPrefix(rest, "/*"):
			n := strings.Index(rest[2:], "*/")
			if n < 0 {
				return nil, errors.New("unterminated /* comment")
			}
			if strings.Contains(rest[2:2+n], "/*") {
				return nil, errors.New("nested /* comments are not supported")
			}
			i += n + 3
		case c == '\'' || c == '"' || c == '`':
			end := closing(rest, c)
			if end < 0 {
				return nil, fmt.Errorf("unterminated %c quote", c)
			}
			i += end
			hasCode = true
		case c == '$':
			return nil, errors.New("heredocs ($...$) are not supported")
		case c == ';':
			cut(i)
			start = i + 1
		case c != ' ' && c != '\t' && c != '\r' && c != '\n':
			hasCode = true
		}
	}
	cut(len(sql))
	return statements, nil
}

// closing returns the index of the quote that closes s[0], or -1. A backslash
// escapes the next byte, and a doubled quote is read as two quoted parts in a
// row.
func closing(s string, quote byte) int {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case quote:
			return i
		}
	}
	return -1
}
