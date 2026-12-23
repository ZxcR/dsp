// Package migrations holds the ClickHouse migrations of lab, built into the
// binary.
package migrations

import "embed"

// Files are the NNNN_name.sql files of this directory.
//
//go:embed *.sql
var Files embed.FS
