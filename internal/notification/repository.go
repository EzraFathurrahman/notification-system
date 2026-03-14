package notification

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/EzraFathurrahman/notification-system/pkg/logger"
	"go.uber.org/zap"
)

type Repository interface {
	Save(ctx context.Context, n *Notification) error
	UpdateStatus(ctx context.Context, id string, status string) error
	FindByOrderID(ctx context.Context, orderID string) (*Notification, error)
	FindLastByUserID(ctx context.Context, userID string) (*Notification, error)
}

type postgresRepository struct {
	db *sql.DB
}

func NewRepository(db *sql.DB) Repository {
	return &postgresRepository{db: db}
}

func (r *postgresRepository) Save(ctx context.Context, n *Notification) error {
	query := `
		INSERT INTO notifications (id, order_id, user_id, channel, status, retry_count, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`

	_, err := r.db.ExecContext(ctx, query,
		n.ID,
		n.OrderID,
		n.UserID,
		n.Channel,
		n.Status,
		n.RetryCount,
		n.CreatedAt,
		n.UpdatedAt,
	)
	if err != nil {
		logger.Error(ctx, "failed to save notification",
			zap.String("notification_id", n.ID),
			zap.Error(err),
		)
		return fmt.Errorf("save notification: %w", err)
	}

	return nil
}

func (r *postgresRepository) UpdateStatus(ctx context.Context, id string, status string) error {
	query := `
		UPDATE notifications
		SET status = $1, updated_at = NOW()
		WHERE id = $2
	`

	_, err := r.db.ExecContext(ctx, query, status, id)
	if err != nil {
		logger.Error(ctx, "failed to update notification status",
			zap.String("notification_id", id),
			zap.String("status", status),
			zap.Error(err),
		)
		return fmt.Errorf("update notification status: %w", err)
	}

	return nil
}

func (r *postgresRepository) FindByOrderID(ctx context.Context, orderID string) (*Notification, error) {
	query := `
		SELECT id, order_id, user_id, channel, status, retry_count, created_at, updated_at
		FROM notifications
		WHERE order_id = $1
	`

	n := &Notification{}
	err := r.db.QueryRowContext(ctx, query, orderID).Scan(
		&n.ID,
		&n.OrderID,
		&n.UserID,
		&n.Channel,
		&n.Status,
		&n.RetryCount,
		&n.CreatedAt,
		&n.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find notification by order id: %w", err)
	}

	return n, nil
}

func (r *postgresRepository) FindLastByUserID(ctx context.Context, userID string) (*Notification, error) {
	query := `
		SELECT id, order_id, user_id, channel, status, retry_count, created_at, updated_at
		FROM notifications
		WHERE user_id = $1
		ORDER BY created_at DESC
		LIMIT 1
	`

	n := &Notification{}
	err := r.db.QueryRowContext(ctx, query, userID).Scan(
		&n.ID,
		&n.OrderID,
		&n.UserID,
		&n.Channel,
		&n.Status,
		&n.RetryCount,
		&n.CreatedAt,
		&n.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		logger.Error(ctx, "failed to find last notification by user id",
			zap.String("user_id", userID),
			zap.Error(err),
		)
		return nil, fmt.Errorf("find last notification by user id: %w", err)
	}

	return n, nil
}
