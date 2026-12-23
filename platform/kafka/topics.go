// Package kafka is how the services write and read the topics of TZ 3.3, and
// how those topics are created.
package kafka

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"dsp-lab/platform/config"
)

// Topic names.
const (
	Events          = "events"
	Bids            = "bids"
	RequestsSample  = "requests.sample"
	CampaignUpdates = "campaign.updates"
	AccountUpdates  = "account.updates"
	// Healthcheck only carries the messages of Health. Working topics have one
	// writer each, so a check must not write into them.
	Healthcheck = "healthcheck"
)

// Acks is how many brokers confirm a write.
type Acks int

// The two levels of the contract.
const (
	AcksLeader Acks = 1
	AcksAll    Acks = -1
)

// Compression of the record batches a producer sends.
type Compression string

// The codecs of the contract.
const (
	NoCompression Compression = "none"
	LZ4           Compression = "lz4"
	Zstd          Compression = "zstd"
)

// Topic is the contract of one topic.
type Topic struct {
	Name        string
	Writer      string // the only service that writes it
	Key         string // what the message key is
	Compacted   bool   // cleanup.policy=compact, otherwise delete after Retention
	Retention   time.Duration
	Compression Compression
	Acks        Acks

	partitions func(config.Partitions) int
}

// The single table of TZ 3.3. It is a contract: change it only with the TZ.
var table = []Topic{
	{
		Name: Events, Writer: "tracker", Key: "bid_id, for the pixel user_id",
		Retention: 3 * 24 * time.Hour, Compression: LZ4, Acks: AcksAll,
		partitions: func(p config.Partitions) int { return p.Events },
	},
	{
		Name: Bids, Writer: "bidder", Key: "bid_id",
		Retention: 24 * time.Hour, Compression: Zstd, Acks: AcksLeader,
		partitions: func(p config.Partitions) int { return p.Bids },
	},
	{
		Name: RequestsSample, Writer: "bidder", Key: "none",
		Retention: 24 * time.Hour, Compression: Zstd, Acks: AcksLeader,
		partitions: func(p config.Partitions) int { return p.RequestsSample },
	},
	{
		Name: CampaignUpdates, Writer: "control", Key: "object kind and number",
		Compacted: true, Compression: NoCompression, Acks: AcksAll,
		partitions: func(p config.Partitions) int { return p.CampaignUpdates },
	},
	{
		Name: AccountUpdates, Writer: "billing", Key: "advertiser_id",
		Compacted: true, Compression: NoCompression, Acks: AcksAll,
		partitions: func(p config.Partitions) int { return p.AccountUpdates },
	},
	{
		Name: Healthcheck, Writer: "kafkactl health", Key: "none",
		Retention: time.Hour, Compression: NoCompression, Acks: AcksAll,
		partitions: func(config.Partitions) int { return 1 },
	},
}

// Lookup returns the contract of a topic.
func Lookup(name string) (Topic, error) {
	for _, t := range table {
		if t.Name == name {
			return t, nil
		}
	}
	return Topic{}, fmt.Errorf("kafka: unknown topic %q", name)
}

// workingTopic is Lookup without the health check topic.
func workingTopic(name string) (Topic, error) {
	if name == Healthcheck {
		return Topic{}, fmt.Errorf("kafka: topic %q belongs to the health check", name)
	}
	return Lookup(name)
}

// parseBrokers splits "host:port,host:port".
func parseBrokers(list string) ([]string, error) {
	if list == "" {
		return nil, errors.New("kafka: kafka.brokers is not set (DSP_KAFKA_BROKERS)")
	}
	brokers := strings.Split(list, ",")
	for i, b := range brokers {
		brokers[i] = strings.TrimSpace(b)
		if brokers[i] == "" {
			return nil, errors.New("kafka: kafka.brokers has an empty address")
		}
	}
	return brokers, nil
}

// newClient checks the broker list and creates a franz-go client. No logger is
// set: the library must not write anything about messages.
func newClient(brokers string, opts ...kgo.Opt) (*kgo.Client, error) {
	seeds, err := parseBrokers(brokers)
	if err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(seeds...)}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka: new client: %w", err)
	}
	return cl, nil
}
