// Package kafka provides a thin wrapper around franz-go for publishing telemetry and events.
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

type kgoClient interface {
	Ping(ctx context.Context) error
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

// Producer wraps a Kafka client with simple synchronous publish helpers and metrics tracking.
type Producer struct {
	client  kgoClient
	metrics *metrics.Metrics
}

// NewProducer creates a Producer configured with the given Kafka seed brokers.
func NewProducer(brokers []string, m *metrics.Metrics, extraOpts ...kgo.Opt) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("at least one Kafka broker is required")
	}

	opts := make([]kgo.Opt, 0, 1+len(extraOpts))
	opts = append(opts, kgo.SeedBrokers(brokers...))
	opts = append(opts, extraOpts...)

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", err)
	}

	return &Producer{
		client:  cl,
		metrics: m,
	}, nil
}

// Ping verifies connectivity to at least one configured Kafka broker.
func (p *Producer) Ping(ctx context.Context) error {
	if p == nil || p.client == nil {
		return errors.New("kafka producer is not initialized")
	}
	return p.client.Ping(ctx)
}

// Publish synchronously sends a record to topic with an optional partition key.
func (p *Producer) Publish(ctx context.Context, topic, key string, value []byte) error {
	if p == nil || p.client == nil {
		return errors.New("kafka producer is not initialized")
	}
	if topic == "" {
		return errors.New("kafka topic must not be empty")
	}

	var keyBytes []byte
	if key != "" {
		keyBytes = []byte(key)
	}

	rec := &kgo.Record{
		Topic: topic,
		Key:   keyBytes,
		Value: value,
	}

	if err := p.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		if p.metrics != nil {
			p.metrics.IncKafkaError(topic)
		}
		return fmt.Errorf("produce to %q: %w", topic, err)
	}

	if p.metrics != nil {
		p.metrics.IncKafkaPublished(topic)
	}
	return nil
}

// PublishJSON marshals payload as JSON and synchronously publishes it to topic.
func (p *Producer) PublishJSON(ctx context.Context, topic, key string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal JSON for %q: %w", topic, err)
	}
	return p.Publish(ctx, topic, key, data)
}

// Close flushes pending records and closes the underlying Kafka client.
func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}
