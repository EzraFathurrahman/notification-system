package notification

import "time"

// domain model — mapping ke tabel notifications di PostgreSQL
type Notification struct {
	ID         string    `json:"id" db:"id"`
	OrderID    string    `json:"order_id" db:"order_id"`
	UserID     string    `json:"user_id" db:"user_id"`
	Channel    string    `json:"channel" db:"channel"`
	Status     string    `json:"status" db:"status"`
	RetryCount int       `json:"retry_count" db:"retry_count"`
	CreatedAt  time.Time `json:"created_at" db:"created_at"`
	UpdatedAt  time.Time `json:"updated_at" db:"updated_at"`
}

// channel constants
const (
	ChannelEmail = "EMAIL"
	ChannelSMS   = "SMS"
	ChannelPush  = "PUSH"
)

// status constants
const (
	StatusPending = "pending"
	StatusSent    = "sent"
	StatusFailed  = "failed"
)

// event yang di-consume dari Kafka topic order.created
// harus sama persis sama OrderCreatedEvent di order package
type OrderCreatedEvent struct {
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	Amount    float64   `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}

// user preference — mock, di production ini dari DB/service lain
type UserPreference struct {
	UserID  string
	Channel string
}
