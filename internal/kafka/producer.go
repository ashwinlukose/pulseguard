package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ashwinlukose/pulseguard/gateway-go/internal/metrics"
	"github.com/ashwinlukose/pulseguard/gateway-go/internal/models"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Producer struct {
	client *kgo.Client
	topic  string
}

func NewProducer(brokersCSV string, topic string) (*Producer, error) {
	brokers := strings.Split(brokersCSV, ",")
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping kafka brokers: %w", err)
	}

	return &Producer{
		client: client,
		topic:  topic,
	}, nil
}

func (p *Producer) PublishTelemetry(ctx context.Context, event models.TelemetryEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal telemetry event: %w", err)
	}

	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(event.ServiceName),
		Value: payload,
	}

	start := time.Now()
	err = p.client.ProduceSync(ctx, record).FirstErr()
	metrics.KafkaPublishDuration.WithLabelValues(p.topic).Observe(time.Since(start).Seconds())
	if err != nil {
		return fmt.Errorf("produce record: %w", err)
	}
	return nil
}

func (p *Producer) Close() {
	p.client.Close()
}