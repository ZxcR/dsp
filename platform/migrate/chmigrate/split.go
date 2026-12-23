package chmigrate

import (
	"errors"
	"fmt"
	"strings"
)

// split cuts a file into statements, since ClickHouse takes one per query. It
// cuts at the semicolons outside of comments and quotes and drops parts that
// hold only comments. Heredocs and nested comments are refused rather than cut
// wrongly.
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
// escapes the next byte; a doubled quote reads as two quoted parts in a row.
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
