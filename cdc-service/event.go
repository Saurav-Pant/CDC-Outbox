package internal

import (
	"context"
	"log"
	"os"
)

var publisher *Publisher

func init() {
	brokers := []string{os.Getenv("KAFKA_BROKERS")}
	if len(brokers) == 0 || brokers[0] == "" {
		brokers = []string{"localhost:9092"}
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "orders"
	}

	publisher = NewPublisher(brokers, topic)
	log.Printf("Kafka publisher initialized: brokers=%v, topic=%s", brokers, topic)
}

func processEvent(ctx context.Context, event *OutboxEvent) error {
	if err := publisher.PublishEvent(ctx, event); err != nil {
		return err
	}
	log.Printf("Published event to Kafka: OrderID=%d", event.OrderID)
	return nil
}
