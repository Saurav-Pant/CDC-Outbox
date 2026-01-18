package model

type OrderEvent struct {
	EventType string                 `json:"event_type"`
	OrderID   int64                  `json:"order_id"`
	UserID    int64                  `json:"user_id"`
	Amount    float64                `json:"amount"`
	Items     []OrderItem            `json:"items,omitempty"`
	Meta      map[string]interface{} `json:"meta,omitempty"`
}

type OrderItem struct {
	ProductID int64   `json:"product_id"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

type Notification struct {
	ID        int64  `json:"id"`
	UserID    int64  `json:"user_id"`
	Message   string `json:"message"`
	CreatedAt string `json:"created_at,omitempty"`
	SentAt    string `json:"sent_at,omitempty"`
}
