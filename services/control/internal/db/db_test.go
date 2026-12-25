package db

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
)

func TestUnavailableAndCause(t *testing.T) {
	const value = "value-of-a-query"
	var semantic struct {
		Hours []uint32 `json:"hours"`
	}
	badJSON := json.Unmarshal([]byte(`{"hours":"`+value+`"}`), &semantic)
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	for _, tt := range []struct {
		name        string
		err         error
		unavailable bool
		cause       string
	}{
		{"network", refused, true, "database unreachable"},
		{"broken answer", io.ErrUnexpectedEOF, true, ""},
		{"closed pool", puddle.ErrClosedPool, true, ""},
		{"deadline", context.DeadlineExceeded, true, "timeout"},
		{"canceled", context.Canceled, true, "canceled"},
		{"shutting down", &pgconn.PgError{Code: "57P01"}, true, "postgres 57P01"},
		{"too many connections", &pgconn.PgError{Code: "53300"}, true, "postgres 53300"},
		{"connection lost", &pgconn.PgError{Code: "08006"}, true, "postgres 08006"},
		{"constraint", &pgconn.PgError{Code: "23505", TableName: "segment", Message: value}, false, "postgres 23505 segment"},
		{"deadlock", &pgconn.PgError{Code: "40P01"}, false, "postgres 40P01"},
		{"damaged file of the server", &pgconn.PgError{Code: "58030"}, false, "postgres 58030"},
		{"mistake of the code", errors.New(value), false, "*errors.errorString"},
		{"damaged row", pgx.ScanArgError{FieldName: "targeting", Err: errors.New(value)}, false,
			"cannot read the column targeting"},
		{"damaged JSON", badJSON, false, `wrong JSON at "/hours"`},
		// The error numbers of files look like errors of a network.
		{"link", &os.LinkError{Op: "rename", Old: value, New: value, Err: syscall.EISDIR}, false,
			"files: rename: is a directory"},
		{"path", &fs.PathError{Op: "open", Path: value, Err: syscall.ENOSPC}, false,
			"files: open: no space left on device"},
	} {
		err := Step("outer", fmt.Errorf("wrapped: %w", Step("inner", tt.err)))
		if got := Unavailable(err); got != tt.unavailable {
			t.Errorf("%s: unavailable %v", tt.name, got)
		}
		got := Cause(err)
		if !strings.HasPrefix(got, "outer: inner: ") || strings.Contains(got, value) ||
			(tt.cause != "" && got != "outer: inner: "+tt.cause) {
			t.Errorf("%s: cause %q", tt.name, got)
		}
	}
}
