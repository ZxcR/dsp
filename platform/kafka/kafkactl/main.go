// Command kafkactl prepares and checks Kafka.
//
//	kafkactl topics  creates the missing topics and reports differences in the others
//	kafkactl health  sends a message through Kafka
//
// It reads the usual settings; DSP_KAFKA_BROKERS names the cluster and, for
// topics, DSP_KAFKA_REPLICATION and a profile give the sizing.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dsp-lab/platform/config"
	"dsp-lab/platform/kafka"
)

const timeout = 30 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run returns the exit code: 0 done, 1 failed or a topic differs, 2 wrong usage.
func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	if len(args) != 1 || (args[0] != "topics" && args[0] != "health") {
		_, _ = fmt.Fprintln(stderr, "usage: kafkactl topics|health")
		return 2
	}
	cfg, err := config.Load(environ)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if args[0] == "health" {
		if err := kafka.Health(ctx, cfg.Kafka.Brokers); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		_, _ = fmt.Fprintln(stdout, "kafka: a message went through")
		return 0
	}

	created, mismatches, err := kafka.EnsureTopics(ctx, cfg.Kafka)
	for _, name := range created {
		_, _ = fmt.Fprintln(stdout, "created topic", name)
	}
	for _, m := range mismatches {
		_, _ = fmt.Fprintln(stdout, m)
	}
	switch {
	case err != nil:
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	case len(mismatches) > 0:
		_, _ = fmt.Fprintln(stderr, "topics differ from the contract; nothing was changed in them")
		return 1
	case len(created) == 0:
		_, _ = fmt.Fprintln(stdout, "all topics are as expected")
	}
	return 0
}
