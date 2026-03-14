package order

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/pkg/cache"
	"github.com/EzraFathurrahman/notification-system/pkg/kafka"
	"github.com/EzraFathurrahman/notification-system/pkg/logger"
)

const (
	orderCacheTTL     = 5 * time.Minute
	orderCacheKey     = "order:%s" // order:{id}
	topicOrderCreated = "order.created"
)

type Service interface {
	CreateOrder(ctx context.Context, req CreateOrderRequest) (*CreateOrderResponse, error)
	GetOrder(ctx context.Context, id string) (*Order, error)
}

type service struct {
	repo     Repository
	cache    *cache.RedisClient
	producer *kafka.Producer
}

func NewService(repo Repository, cache *cache.RedisClient, producer *kafka.Producer) Service {
	return &service{
		repo:     repo,
		cache:    cache,
		producer: producer,
	}
}

func (s *service) CreateOrder(ctx context.Context, req CreateOrderRequest) (*CreateOrderResponse, error) {
	// 1. validasi input
	if req.UserID == "" {
		return nil, fmt.Errorf("user_id is required")
	}
	if req.Amount <= 0 {
		return nil, fmt.Errorf("amount must be greater than 0")
	}
	if req.IdempotencyKey == "" {
		return nil, fmt.Errorf("idempotency_key is required")
	}

	// 2. cek idempotency — prevent duplicate order
	existing, err := s.repo.FindByIdempotencyKey(ctx, req.IdempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("check idempotency: %w", err)
	}
	if existing != nil {
		logger.Info(ctx, "duplicate order request, returning existing",
			zap.String("order_id", existing.ID),
			zap.String("idempotency_key", req.IdempotencyKey),
		)
		return &CreateOrderResponse{ID: existing.ID, Status: existing.Status}, nil
	}

	// 3. buat order baru
	order := &Order{
		ID:             uuid.New().String(),
		UserID:         req.UserID,
		Amount:         req.Amount,
		Status:         "pending",
		IdempotencyKey: req.IdempotencyKey,
		CreatedAt:      time.Now(),
	}

	// 4. save ke database
	if err := s.repo.Save(ctx, order); err != nil {
		return nil, fmt.Errorf("save order: %w", err)
	}

	// 5. publish event ke Kafka
	event := OrderCreatedEvent{
		OrderID:   order.ID,
		UserID:    order.UserID,
		Amount:    order.Amount,
		CreatedAt: order.CreatedAt,
	}

	if err := s.producer.Publish(ctx, topicOrderCreated, order.ID, event); err != nil {
		// jangan fail request — order udah tersimpan di DB
		// notification service akan ketinggalan event ini, tapi order tetap valid
		// ini tradeoff: availability > consistency di layer notifikasi
		logger.Warn(ctx, "failed to publish order created event, order still saved",
			zap.String("order_id", order.ID),
			zap.Error(err),
		)
	}

	logger.Info(ctx, "order created successfully",
		zap.String("order_id", order.ID),
		zap.String("user_id", order.UserID),
		zap.Float64("amount", order.Amount),
	)

	return &CreateOrderResponse{ID: order.ID, Status: order.Status}, nil
}

func (s *service) GetOrder(ctx context.Context, id string) (*Order, error) {
	// 1. cek cache dulu
	var cached Order
	cacheKey := fmt.Sprintf(orderCacheKey, id)

	err := s.cache.Get(ctx, cacheKey, &cached)
	if err == nil {
		logger.Info(ctx, "order cache hit", zap.String("order_id", id))
		return &cached, nil
	}

	// kalau error bukan cache miss, log tapi tetap lanjut ke DB
	if err != redis.Nil {
		logger.Warn(ctx, "redis get error, falling back to db",
			zap.String("order_id", id),
			zap.Error(err),
		)
	}

	// 2. query database
	order, err := s.repo.FindByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("find order: %w", err)
	}
	if order == nil {
		return nil, nil // not found
	}

	// 3. simpan ke cache
	if err := s.cache.Set(ctx, cacheKey, order, orderCacheTTL); err != nil {
		// cache error jangan fail request
		logger.Warn(ctx, "failed to cache order",
			zap.String("order_id", id),
			zap.Error(err),
		)
	}

	logger.Info(ctx, "order fetched from db", zap.String("order_id", id))
	return order, nil
}
