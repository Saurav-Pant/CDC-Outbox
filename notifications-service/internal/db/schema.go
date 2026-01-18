package db

import (
	"context"
	"fmt"
)

func InitSchema(ctx context.Context) error {
	sql := `
		CREATE TABLE IF NOT EXISTS notifications (
			id SERIAL PRIMARY KEY,
			user_id INT NOT NULL,
			message TEXT NOT NULL,
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
			sent_at TIMESTAMP NULL
		);
	`

	_, err := DB.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("failed to create notifications table: %w", err)
	}

	fmt.Println("Table 'notifications' ensured")
	return nil
}
