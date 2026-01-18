package main

import (
	"context"
	"log"

	internal "outbox_cdc/cdc-service"
	"outbox_cdc/cdc-service/db"

	"github.com/joho/godotenv"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: Error loading .env file: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := db.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	replConn, err := db.ConnectReplication(ctx)
	if err != nil {
		log.Fatalf("Failed to connect for replication: %v", err)
	}
	defer replConn.Close(ctx)

	if err := internal.StartCDC(ctx, replConn, db.DB); err != nil {
		log.Fatalf("CDC failed: %v", err)
	}
}
