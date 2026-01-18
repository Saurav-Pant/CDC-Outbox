package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	slotName        = "orders_outbox_slot"
	publicationName = "orders_outbox_pub"
	tableName       = "orders_outbox"
)

type OutboxEvent struct {
	ID        int64           `json:"id"`
	OrderID   int64           `json:"order_id"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

func StartCDC(ctx context.Context, db *pgx.Conn, pool *pgxpool.Pool) error {
	sysident, err := pglogrepl.IdentifySystem(ctx, db.PgConn())
	if err != nil {
		return fmt.Errorf("failed to identify system: %w", err)
	}

	log.Printf("SystemID: %s, XLogPos: %s", sysident.SystemID, sysident.XLogPos)

	if err := ensureOutboxTable(ctx, pool); err != nil {
		return fmt.Errorf("failed to ensure outbox table: %w", err)
	}

	if err := ensurePublication(ctx, pool); err != nil {
		return fmt.Errorf("failed to ensure publication: %w", err)
	}

	lsn, err := createReplicationSlot(ctx, db, pool, sysident.XLogPos)
	if err != nil {
		return fmt.Errorf("failed to create replication slot: %w", err)
	}

	log.Printf("Starting replication from LSN: %s", lsn)

	err = pglogrepl.StartReplication(
		ctx,
		db.PgConn(),
		slotName,
		lsn,
		pglogrepl.StartReplicationOptions{
			PluginArgs: []string{
				"proto_version '1'",
				fmt.Sprintf("publication_names '%s'", publicationName),
			},
		},
	)
	if err != nil {
		return fmt.Errorf("failed to start replication: %w", err)
	}

	log.Println("CDC started, listening for changes on orders_outbox table...")

	return processReplicationMessages(ctx, db)
}
