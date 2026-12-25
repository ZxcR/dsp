package config

import (
	"fmt"
	"io"
	"log/slog"
)

const redacted = "[redacted]"

// Secret is a value that must not reach logs or error texts. Printing or
// encoding it gives a placeholder, and Reveal returns the value.
//
// This does not protect a Secret kept in an unexported field of another struct:
// fmt reads such a field by reflection, calls no method of it and prints the
// value. Do not log or format such a struct. A conversion to string gives the
// value too.
type Secret string

// Secrets is the explicit list of secret settings. Each one is set by the
// environment variable named in its tag.
type Secrets struct {
	TokenKeys          Secret `env:"DSP_TOKEN_KEYS"`
	PostgresPassword   Secret `env:"DSP_POSTGRES_PASSWORD"`
	ClickHousePassword Secret `env:"DSP_CLICKHOUSE_PASSWORD"`
	ControlAdminKey    Secret `env:"DSP_CONTROL_ADMIN_KEY"`
}

// Reveal returns the value for the code that really needs it.
func (s Secret) Reveal() string { return string(s) }

// String implements fmt.Stringer.
func (Secret) String() string { return redacted }

// Format implements fmt.Formatter, which covers %x, %#v and other verbs that
// would bypass String.
func (Secret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue implements slog.LogValuer.
func (Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalText implements encoding.TextMarshaler, used by JSON and YAML.
func (Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }
