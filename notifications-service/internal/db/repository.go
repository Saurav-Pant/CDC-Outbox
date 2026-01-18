package db

import (
	"context"
	"fmt"
)

func CreateNotification(ctx context.Context, userID int64, message string) error {
	_, err := DB.Exec(ctx, `
		INSERT INTO notifications (user_id, message, created_at)
		VALUES ($1, $2, NOW())
	`, userID, message)
	if err != nil {
		return fmt.Errorf("failed to create notification: %w", err)
	}
	return nil
}
