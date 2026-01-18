package model

import "encoding/json"

type Order struct {
	ID        int64   `json:"id"`
	UserID    int64   `json:"user_id"`
	Amount    float64 `json:"amount"`
	CreatedAt string  `json:"created_at,omitempty"`
}

type CreateOrderRequest struct {
	UserID int64                  `json:"user_id" validate:"required"`
	Amount float64                `json:"amount" validate:"required,gt=0"`
	Items  []OrderItem            `json:"items,omitempty"`
	Meta   map[string]interface{} `json:"meta,omitempty"`
}

type OrderItem struct {
	ProductID int64   `json:"product_id"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

type CreateOrderResponse struct {
	OrderID int64  `json:"order_id"`
	Message string `json:"message"`
}

type OutboxEvent struct {
	EventType string                 `json:"event_type"`
	OrderID   int64                  `json:"order_id"`
	UserID    int64                  `json:"user_id"`
	Amount    float64                `json:"amount"`
	Items     []OrderItem            `json:"items,omitempty"`
	Meta      map[string]interface{} `json:"meta,omitempty"`
}

func (e *OutboxEvent) ToJSON() ([]byte, error) {
	return json.Marshal(e)
}
