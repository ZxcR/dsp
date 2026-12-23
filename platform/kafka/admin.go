package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"dsp-lab/platform/config"
)

// Mismatch is a difference between a topic and its contract.
type Mismatch struct {
	Topic, Param, Want, Got string
}

func (m Mismatch) String() string {
	return fmt.Sprintf("topic %s, parameter %s: expected %s, got %s", m.Topic, m.Param, m.Want, m.Got)
}

const metadataAge = 100 * time.Millisecond

// wantedTopic is a topic as it must be in the cluster.
type wantedTopic struct {
	name       string
	partitions int
	replicas   int
	configs    map[string]string
}

// wanted turns the table and the sizing of a profile into what to create.
func wanted(cfg config.Kafka) ([]wantedTopic, error) {
	minISR := map[int]int{1: 1, 3: 2}[cfg.Replication]
	if minISR == 0 {
		return nil, errors.New("kafka: kafka.replication must be 1 or 3 (DSP_KAFKA_REPLICATION)")
	}
	if cfg.RetentionBytes < 0 {
		return nil, errors.New("kafka: kafka.retention_bytes is negative")
	}
	out := make([]wantedTopic, 0, len(table))
	for _, t := range table {
		w := wantedTopic{name: t.Name, partitions: t.partitions(cfg.Partitions), replicas: cfg.Replication}
		if w.partitions <= 0 {
			return nil, fmt.Errorf("kafka: kafka.partitions.%s is not set", t.Name)
		}
		w.configs = map[string]string{
			"min.insync.replicas": strconv.Itoa(minISR),
			"compression.type":    "producer", // the producer compresses, the broker keeps it
		}
		if t.Compacted {
			w.configs["cleanup.policy"] = "compact"
		} else {
			w.configs["cleanup.policy"] = "delete"
			w.configs["retention.ms"] = strconv.FormatInt(t.Retention.Milliseconds(), 10)
			bytes := int64(-1) // no limit
			if cfg.RetentionBytes > 0 && t.Name != Healthcheck {
				bytes = cfg.RetentionBytes
			}
			w.configs["retention.bytes"] = strconv.FormatInt(bytes, 10)
		}
		out = append(out, w)
	}
	return out, nil
}

// EnsureTopics creates the missing topics and compares the existing ones with
// the contract. It never changes an existing topic: differences are returned.
func EnsureTopics(ctx context.Context, cfg config.Kafka) (created []string, mismatches []Mismatch, err error) {
	topics, err := wanted(cfg)
	if err != nil {
		return nil, nil, err
	}
	// Listings are cached for MetadataMinAge: with the default of 5 seconds
	// waiting for a created topic takes that long.
	cl, err := newClient(cfg.Brokers, kgo.MetadataMinAge(metadataAge))
	if err != nil {
		return nil, nil, err
	}
	defer cl.Close()
	return ensure(ctx, kadm.NewClient(cl), topics)
}

func ensure(ctx context.Context, adm *kadm.Client, topics []wantedTopic) (created []string, mismatches []Mismatch, err error) {
	names := make([]string, len(topics))
	for i, w := range topics {
		names[i] = w.name
	}
	existing, err := adm.ListTopics(ctx, names...)
	if err != nil {
		return nil, nil, fmt.Errorf("kafka: list topics: %w", err)
	}
	return reconcile(ctx, adm, topics, existing)
}

// reconcile works from a listing that may be stale by now.
func reconcile(ctx context.Context, adm *kadm.Client, topics []wantedTopic, existing kadm.TopicDetails) (created []string, mismatches []Mismatch, err error) {
	for _, w := range topics {
		detail, ok := existing[w.name]
		if !ok || errors.Is(detail.Err, kerr.UnknownTopicOrPartition) {
			err := create(ctx, adm, w)
			if err == nil {
				created = append(created, w.name)
				continue
			}
			if !errors.Is(err, kerr.TopicAlreadyExists) {
				return created, mismatches, err
			}
			// Another run created it meanwhile: compare it like any other.
			if detail, err = reread(ctx, adm, w.name); err != nil {
				return created, mismatches, err
			}
		}
		if detail.Err != nil {
			return created, mismatches, fmt.Errorf("kafka: describe topic %s: %w", w.name, detail.Err)
		}
		found, err := compare(ctx, adm, w, detail)
		if err != nil {
			return created, mismatches, err
		}
		mismatches = append(mismatches, found...)
	}
	return created, mismatches, waitVisible(ctx, adm, created)
}

// reread describes a topic that was just created by someone else.
func reread(ctx context.Context, adm *kadm.Client, name string) (kadm.TopicDetail, error) {
	if err := waitVisible(ctx, adm, []string{name}); err != nil {
		return kadm.TopicDetail{}, err
	}
	details, err := adm.ListTopics(ctx, name)
	if err != nil {
		return kadm.TopicDetail{}, fmt.Errorf("kafka: list topic %s: %w", name, err)
	}
	return details[name], nil
}

func create(ctx context.Context, adm *kadm.Client, w wantedTopic) error {
	configs := make(map[string]*string, len(w.configs))
	for k, v := range w.configs {
		configs[k] = kadm.StringPtr(v)
	}
	responses, err := adm.CreateTopics(ctx, int32(w.partitions), int16(w.replicas), configs, w.name)
	if err == nil {
		err = responses[w.name].Err
		if err != nil && responses[w.name].ErrMessage != "" {
			err = fmt.Errorf("%w: %s", err, responses[w.name].ErrMessage)
		}
	}
	if err != nil {
		return fmt.Errorf("kafka: create topic %s: %w", w.name, err)
	}
	return nil
}

// waitVisible returns once the brokers report the new topics with leaders, so
// that a following run or producer sees them.
func waitVisible(ctx context.Context, adm *kadm.Client, names []string) error {
	if len(names) == 0 {
		return nil
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		details, err := adm.ListTopics(ctx, names...)
		if err != nil {
			return fmt.Errorf("kafka: list created topics: %w", err)
		}
		visible := 0
		for _, d := range details {
			if d.Err == nil && len(d.Partitions) > 0 && leadersKnown(d) {
				visible++
			}
		}
		if visible == len(names) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka: created topics are not visible yet: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func leadersKnown(d kadm.TopicDetail) bool {
	for _, p := range d.Partitions {
		if p.Leader < 0 {
			return false
		}
	}
	return true
}

func compare(ctx context.Context, adm *kadm.Client, w wantedTopic, detail kadm.TopicDetail) ([]Mismatch, error) {
	var replicas []int // of each partition
	for _, p := range detail.Partitions.Sorted() {
		replicas = append(replicas, len(p.Replicas))
	}
	resources, err := adm.DescribeTopicConfigs(ctx, w.name)
	var resource kadm.ResourceConfig
	if err == nil {
		resource, err = resources.On(w.name, nil)
	}
	if err == nil {
		err = resource.Err
	}
	if err != nil {
		return nil, fmt.Errorf("kafka: describe settings of topic %s: %w", w.name, err)
	}
	settings := map[string]string{}
	for _, c := range resource.Configs {
		settings[c.Key] = c.MaybeValue()
	}
	return differences(w, replicas, settings), nil
}

// differences compares a topic of the cluster, given by the replica count of
// each partition and by its settings, with what it must be.
func differences(w wantedTopic, replicas []int, settings map[string]string) []Mismatch {
	var out []Mismatch
	differ := func(param, want, got string) {
		if want != got {
			out = append(out, Mismatch{w.name, param, want, got})
		}
	}
	differ("partitions", strconv.Itoa(w.partitions), strconv.Itoa(len(replicas)))
	for _, n := range replicas {
		if n != w.replicas {
			differ("replicas", strconv.Itoa(w.replicas), strconv.Itoa(n))
			break // one line, not one per partition
		}
	}
	for _, key := range []string{"cleanup.policy", "retention.ms", "retention.bytes", "min.insync.replicas", "compression.type"} {
		if want, ok := w.configs[key]; ok {
			differ(key, want, settings[key])
		}
	}
	return out
}
