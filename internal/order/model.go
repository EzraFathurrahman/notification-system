package order

import "time"

// domain model — mapping ke tabel orders di PostgreSQL
type Order struct {
	ID             string    `json:"id" db:"id"`
	UserID         string    `json:"user_id" db:"user_id"`
	Amount         float64   `json:"amount" db:"amount"`
	Status         string    `json:"status" db:"status"`
	IdempotencyKey string    `json:"-" db:"idempotency_key"`
	CreatedAt      time.Time `json:"created_at" db:"created_at"`
}

// request dari HTTP client
type CreateOrderRequest struct {
	UserID         string  `json:"user_id"`
	Amount         float64 `json:"amount"`
	IdempotencyKey string  `json:"idempotency_key"`
}

// response ke HTTP client
type CreateOrderResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

// event yang di-publish ke Kafka topic order.created
// dipisah dari Order struct biar event contract stabil
// kalau Order berubah, event shape ke Kafka gak ikut berubah
type OrderCreatedEvent struct {
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	Amount    float64   `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}
