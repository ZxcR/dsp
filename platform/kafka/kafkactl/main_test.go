package main

import (
	"context"
	"strings"
	"testing"
)

// The commands themselves are tested against Kafka in platform/kafka; here only
// what the program decides without it.
func TestRunErrors(t *testing.T) {
	const dir = "DSP_CONFIG_DIR=../../../configs"
	tests := []struct {
		name string
		args []string
		env  []string
		code int
		want string
	}{
		{"no command", nil, nil, 2, "usage"},
		{"unknown command", []string{"drop"}, nil, 2, "usage"},
		{"extra argument", []string{"topics", "x"}, nil, 2, "usage"},
		{"bad settings", []string{"topics"}, []string{dir, "DSP_NOPE=1"}, 1, "unknown environment variable DSP_NOPE"},
		{"health without brokers", []string{"health"}, []string{dir}, 1, "DSP_KAFKA_BROKERS"},
		{"topics without replication", []string{"topics"}, []string{dir, "DSP_PROFILE=laptop", "DSP_KAFKA_BROKERS=127.0.0.1:1"}, 1, "DSP_KAFKA_REPLICATION"},
		{"topics without profile", []string{"topics"}, []string{dir, "DSP_KAFKA_REPLICATION=1", "DSP_KAFKA_BROKERS=127.0.0.1:1"}, 1, "kafka.partitions.events"},
		{"topics without brokers", []string{"topics"}, []string{dir, "DSP_PROFILE=laptop", "DSP_KAFKA_REPLICATION=1"}, 1, "DSP_KAFKA_BROKERS"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out, errOut strings.Builder
			code := run(context.Background(), tt.args, tt.env, &out, &errOut)
			if code != tt.code || !strings.Contains(errOut.String(), tt.want) {
				t.Errorf("code %d, stderr %q; want %d, %q", code, errOut.String(), tt.code, tt.want)
			}
		})
	}
}
