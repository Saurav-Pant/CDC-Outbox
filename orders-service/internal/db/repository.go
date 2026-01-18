package db

import (
	"context"
	"fmt"

	"orders-service/internal/model"
)

func CreateOrderWithOutbox(ctx context.Context, req *model.CreateOrderRequest) (int64, error) {
	tx, err := DB.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var orderID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (user_id, amount, created_at)
		VALUES ($1, $2, NOW())
		RETURNING id
	`, req.UserID, req.Amount).Scan(&orderID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert order: %w", err)
	}

	outboxEvent := &model.OutboxEvent{
		EventType: "OrderCreated",
		OrderID:   orderID,
		UserID:    req.UserID,
		Amount:    req.Amount,
		Items:     req.Items,
		Meta:      req.Meta,
	}

	payload, err := outboxEvent.ToJSON()
	if err != nil {
		return 0, fmt.Errorf("failed to marshal outbox event: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO orders_outbox (order_id, payload, created_at)
		VALUES ($1, $2, NOW())
	`, orderID, payload)
	if err != nil {
		return 0, fmt.Errorf("failed to insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return orderID, nil
}

func GetOrder(ctx context.Context, orderID int64) (*model.Order, error) {
	var order model.Order
	err := DB.QueryRow(ctx, `
		SELECT id, user_id, amount, created_at::text
		FROM orders
		WHERE id = $1
	`, orderID).Scan(&order.ID, &order.UserID, &order.Amount, &order.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("failed to get order: %w", err)
	}
	return &order, nil
}
