package internal

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func ensureOutboxTable(ctx context.Context, pool *pgxpool.Pool) error {
	query := `
		CREATE TABLE IF NOT EXISTS orders_outbox (
			id SERIAL PRIMARY KEY,
			order_id INT NOT NULL,
			payload JSONB NOT NULL,
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		);
	`
	_, err := pool.Exec(ctx, query)
	if err != nil {
		return fmt.Errorf("failed to create orders_outbox table: %w", err)
	}
	log.Println("Table 'orders_outbox' ensured (for CDC monitoring)")
	return nil
}

func ensurePublication(ctx context.Context, pool *pgxpool.Pool) error {
	query := fmt.Sprintf(`
		SELECT EXISTS (
			SELECT 1 FROM pg_publication WHERE pubname = '%s'
		)
	`, publicationName)

	var exists bool
	err := pool.QueryRow(ctx, query).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check publication: %w", err)
	}

	if !exists {
		createQuery := fmt.Sprintf(
			"CREATE PUBLICATION %s FOR TABLE %s",
			publicationName,
			tableName,
		)
		_, err := pool.Exec(ctx, createQuery)
		if err != nil {
			return fmt.Errorf("failed to create publication: %w", err)
		}
		log.Printf("Created publication: %s", publicationName)
	}

	return nil
}

func createReplicationSlot(ctx context.Context, replConn *pgx.Conn, pool *pgxpool.Pool, startLSN pglogrepl.LSN) (pglogrepl.LSN, error) {
	var slotExists bool
	err := pool.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
		slotName,
	).Scan(&slotExists)
	if err != nil {
		return 0, fmt.Errorf("failed to check replication slot: %w", err)
	}

	if slotExists {
		var confirmedLSNStr string
		err := pool.QueryRow(ctx,
			"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = $1",
			slotName,
		).Scan(&confirmedLSNStr)
		if err != nil {
			return 0, fmt.Errorf("failed to get slot LSN: %w", err)
		}

		if confirmedLSNStr != "" {
			confirmedLSN, err := pglogrepl.ParseLSN(confirmedLSNStr)
			if err != nil {
				return 0, fmt.Errorf("failed to parse LSN: %w", err)
			}
			log.Printf("Using existing replication slot: %s at LSN: %s", slotName, confirmedLSN)
			return confirmedLSN, nil
		}
		return startLSN, nil
	}

	result, err := pglogrepl.CreateReplicationSlot(ctx, replConn.PgConn(), slotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{})
	if err != nil {
		return 0, fmt.Errorf("failed to create replication slot: %w", err)
	}

	lsn, err := pglogrepl.ParseLSN(result.ConsistentPoint)
	if err != nil {
		return 0, fmt.Errorf("failed to parse LSN: %w", err)
	}

	log.Printf("Created replication slot: %s at LSN: %s", slotName, lsn)
	return lsn, nil
}
