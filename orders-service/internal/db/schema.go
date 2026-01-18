package db

import (
	"context"
	"fmt"
)

func InitSchema(ctx context.Context) error {
	tables := []struct {
		name string
		sql  string
	}{
		{
			name: "orders",
			sql: `
				CREATE TABLE IF NOT EXISTS orders (
					id SERIAL PRIMARY KEY,
					user_id INT NOT NULL,
					amount DECIMAL(10, 2) NOT NULL,
					created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
				);
			`,
		},
		{
			name: "orders_outbox",
			sql: `
				CREATE TABLE IF NOT EXISTS orders_outbox (
					id SERIAL PRIMARY KEY,
					order_id INT NOT NULL,
					payload JSONB NOT NULL,
					created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
				);
			`,
		},
	}

	for _, table := range tables {
		_, err := DB.Exec(ctx, table.sql)
		if err != nil {
			return fmt.Errorf("failed to create table %s: %w", table.name, err)
		}
		fmt.Printf("Table '%s' ensured\n", table.name)
	}

	return nil
}
