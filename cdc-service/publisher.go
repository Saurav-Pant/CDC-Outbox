package internal

import (
	"context"
	"fmt"

	"github.com/segmentio/kafka-go"
)

type Publisher struct {
	writer *kafka.Writer
}

func NewPublisher(brokers []string, topic string) *Publisher {
	return &Publisher{
		writer: kafka.NewWriter(kafka.WriterConfig{
			Brokers: brokers,
			Topic:   topic,
		}),
	}
}

func (p *Publisher) PublishEvent(ctx context.Context, event *OutboxEvent) error {
	if err := p.writer.WriteMessages(ctx, kafka.Message{
		Value: event.Payload,
		Key:   []byte(fmt.Sprintf("%d", event.OrderID)),
	}); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}
	return nil
}

func (p *Publisher) Close() error {
	return p.writer.Close()
}
