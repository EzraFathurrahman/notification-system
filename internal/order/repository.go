package order

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/EzraFathurrahman/notification-system/pkg/logger"
	"go.uber.org/zap"
)

type Repository interface {
	Save(ctx context.Context, order *Order) error
	FindByID(ctx context.Context, id string) (*Order, error)
	FindByIdempotencyKey(ctx context.Context, key string) (*Order, error)
}

type postgresRepository struct {
	db *sql.DB
}

func NewRepository(db *sql.DB) Repository {
	return &postgresRepository{db: db}
}

func (r *postgresRepository) Save(ctx context.Context, order *Order) error {
	query := `
		INSERT INTO orders (id, user_id, amount, status, idempotency_key, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`

	_, err := r.db.ExecContext(ctx, query,
		order.ID,
		order.UserID,
		order.Amount,
		order.Status,
		order.IdempotencyKey,
		order.CreatedAt,
	)
	if err != nil {
		logger.Error(ctx, "failed to save order",
			zap.String("order_id", order.ID),
			zap.Error(err),
		)
		return fmt.Errorf("save order: %w", err)
	}

	logger.Info(ctx, "order saved to db",
		zap.String("order_id", order.ID),
	)
	return nil
}

func (r *postgresRepository) FindByID(ctx context.Context, id string) (*Order, error) {
	query := `
		SELECT id, user_id, amount, status, created_at
		FROM orders
		WHERE id = $1
	`

	order := &Order{}
	err := r.db.QueryRowContext(ctx, query, id).Scan(
		&order.ID,
		&order.UserID,
		&order.Amount,
		&order.Status,
		&order.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		logger.Error(ctx, "failed to find order by id",
			zap.String("order_id", id),
			zap.Error(err),
		)
		return nil, fmt.Errorf("find order by id: %w", err)
	}

	return order, nil
}

func (r *postgresRepository) FindByIdempotencyKey(ctx context.Context, key string) (*Order, error) {
	query := `
		SELECT id, user_id, amount, status
		FROM orders
		WHERE idempotency_key = $1
	`

	order := &Order{}
	err := r.db.QueryRowContext(ctx, query, key).Scan(
		&order.ID,
		&order.UserID,
		&order.Amount,
		&order.Status,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		logger.Error(ctx, "failed to find order by idempotency key",
			zap.String("idempotency_key", key),
			zap.Error(err),
		)
		return nil, fmt.Errorf("find order by idempotency key: %w", err)
	}

	return order, nil
}
