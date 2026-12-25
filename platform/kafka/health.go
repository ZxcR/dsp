package kafka

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Pinger checks that Kafka answers, for the /readyz of a service that holds no
// Producer.
type Pinger struct{ cl *kgo.Client }

// NewPinger does not connect; Ping does.
func NewPinger(brokers string) (*Pinger, error) {
	cl, err := newClient(brokers)
	if err != nil {
		return nil, err
	}
	return &Pinger{cl: cl}, nil
}

// Ping reports whether a broker answers.
func (p *Pinger) Ping(ctx context.Context) error {
	if err := p.cl.Ping(ctx); err != nil {
		return fmt.Errorf("kafka: ping: %w", err)
	}
	return nil
}

// Close releases the connections.
func (p *Pinger) Close() { p.cl.Close() }

// Health sends a message through Kafka: writes it to the healthcheck topic and
// reads it back. ctx must have a deadline.
func Health(ctx context.Context, brokers string) error {
	t, err := Lookup(Healthcheck)
	if err != nil {
		return err
	}
	return roundTrip(ctx, brokers, t)
}

func roundTrip(ctx context.Context, brokers string, t Topic) error {
	producer, err := newProducer(brokers, t)
	if err != nil {
		return err
	}
	defer producer.close()
	sent := rand.Text()
	offset, err := producer.produce(ctx, producer.cl, 0, []Message{{Value: []byte(sent)}})
	if err != nil {
		return err
	}

	// One record at a known offset, so no group is needed.
	cl, err := newClient(brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{t.Name: {0: kgo.NewOffset().At(offset)}}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()))
	if err != nil {
		return err
	}
	defer cl.Close()
	fetches := cl.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		return fmt.Errorf("kafka: health: read %s: %w", t.Name, err)
	}
	return checkEcho(fetches.Records(), sent)
}

func checkEcho(records []*kgo.Record, sent string) error {
	if len(records) != 1 || string(records[0].Value) != sent {
		return errors.New("kafka: health: read back a different message")
	}
	return nil
}
