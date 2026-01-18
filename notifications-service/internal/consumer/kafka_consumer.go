package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"notifications-service/internal/db"
	"notifications-service/internal/model"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader  *kafka.Reader
	handler *Handler
}

type Handler struct{}

func NewConsumer() (*Consumer, error) {
	brokers := []string{os.Getenv("KAFKA_BROKERS")}
	if brokers[0] == "" {
		brokers = []string{"localhost:9092"}
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "orders"
	}

	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		groupID = "notifications-service"
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	return &Consumer{
		reader:  reader,
		handler: NewHandler(),
	}, nil
}

func NewHandler() *Handler {
	return &Handler{}
}

func (c *Consumer) Start(ctx context.Context) error {
	log.Printf("Starting Kafka consumer...")
	log.Printf("   Topic: %s", c.reader.Config().Topic)
	log.Printf("   Group ID: %s", c.reader.Config().GroupID)
	log.Printf("   Brokers: %v", c.reader.Config().Brokers)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down consumer...")
		c.reader.Close()
	}()

	for {
		msgCtx, cancel := context.WithTimeout(ctx, 5*time.Second)

		message, err := c.reader.FetchMessage(msgCtx)
		if err != nil {
			cancel()
			if err == context.DeadlineExceeded || err == context.Canceled {
				continue
			}
			log.Printf("Error fetching message: %v", err)
			time.Sleep(time.Second)
			continue
		}

		if err := c.handler.ProcessMessage(ctx, message); err != nil {
			log.Printf("Error processing message: %v", err)
			cancel()
			continue
		}

		if err := c.reader.CommitMessages(ctx, message); err != nil {
			log.Printf("Error committing message: %v", err)
		} else {
			log.Printf("Message processed and committed: offset=%d", message.Offset)
		}

		cancel()
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (h *Handler) ProcessMessage(ctx context.Context, msg kafka.Message) error {
	var event model.OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("failed to unmarshal event: %w", err)
	}

	log.Printf("Received event: Type=%s, OrderID=%d, UserID=%d", event.EventType, event.OrderID, event.UserID)

	message := h.createNotificationMessage(&event)

	if err := db.CreateNotification(ctx, event.UserID, message); err != nil {
		return fmt.Errorf("failed to create notification: %w", err)
	}

	log.Printf("Notification created for user %d: %s", event.UserID, message)
	return nil
}

func (h *Handler) createNotificationMessage(event *model.OrderEvent) string {
	switch event.EventType {
	case "OrderCreated":
		return fmt.Sprintf("Order %d has been created successfully! Amount: $%.2f", event.OrderID, event.Amount)
	default:
		return fmt.Sprintf("Order %d event: %s", event.OrderID, event.EventType)
	}
}
