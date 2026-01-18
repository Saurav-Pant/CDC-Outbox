package main

import (
	"context"
	"log"

	"notifications-service/internal/consumer"
	"notifications-service/internal/db"

	"github.com/joho/godotenv"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: .env file not found: %v", err)
	}

	ctx := context.Background()

	if err := db.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	if err := db.InitSchema(ctx); err != nil {
		log.Fatalf("Failed to initialize database schema: %v", err)
	}

	kafkaConsumer, err := consumer.NewConsumer()
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer kafkaConsumer.Close()

	if err := kafkaConsumer.Start(ctx); err != nil {
		log.Fatalf("Consumer error: %v", err)
	}
}
