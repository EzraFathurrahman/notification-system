package notification

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/pkg/kafka"
	"github.com/EzraFathurrahman/notification-system/pkg/logger"
)

const (
	maxRetry = 3
	topicDLQ = "order.created.dlq" // dead letter queue
)

type Service interface {
	ProcessOrderCreated(ctx context.Context, event OrderCreatedEvent) error
	GetUserPreference(ctx context.Context, userID string) UserPreference
}

type service struct {
	repo     Repository
	producer *kafka.Producer // buat publish ke DLQ
}

func NewService(repo Repository, producer *kafka.Producer) Service {
	return &service{
		repo:     repo,
		producer: producer,
	}
}

func (s *service) ProcessOrderCreated(ctx context.Context, event OrderCreatedEvent) error {
	// 1. get user preference — mock, di production dari DB atau user service via gRPC
	pref := s.GetUserPreference(ctx, event.UserID)

	// 2. buat notification record
	n := &Notification{
		ID:         uuid.New().String(),
		OrderID:    event.OrderID,
		UserID:     event.UserID,
		Channel:    pref.Channel,
		Status:     StatusPending,
		RetryCount: 0,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}

	// 3. save ke DB dulu sebelum kirim
	if err := s.repo.Save(ctx, n); err != nil {
		return fmt.Errorf("save notification: %w", err)
	}

	// 4. kirim notifikasi dengan retry
	if err := s.sendWithRetry(ctx, n); err != nil {
		// sudah 3x retry gagal → publish ke DLQ
		logger.Error(ctx, "max retry reached, publishing to DLQ",
			zap.String("notification_id", n.ID),
			zap.String("order_id", event.OrderID),
			zap.Error(err),
		)

		_ = s.producer.Publish(ctx, topicDLQ, n.OrderID, n)
		_ = s.repo.UpdateStatus(ctx, n.ID, StatusFailed)
		return fmt.Errorf("send notification: %w", err)
	}

	// 5. update status sent
	_ = s.repo.UpdateStatus(ctx, n.ID, StatusSent)

	logger.Info(ctx, "notification sent successfully",
		zap.String("notification_id", n.ID),
		zap.String("channel", n.Channel),
		zap.String("order_id", event.OrderID),
	)

	return nil
}

func (s *service) sendWithRetry(ctx context.Context, n *Notification) error {
	var lastErr error

	for attempt := 1; attempt <= maxRetry; attempt++ {
		err := s.send(ctx, n)
		if err == nil {
			return nil
		}

		lastErr = err
		n.RetryCount = attempt

		logger.Warn(ctx, "notification send failed, retrying",
			zap.String("notification_id", n.ID),
			zap.Int("attempt", attempt),
			zap.Int("max_retry", maxRetry),
			zap.Error(err),
		)

		// exponential backoff — 1s, 2s, 4s
		time.Sleep(time.Duration(attempt) * time.Second)
	}

	return fmt.Errorf("failed after %d attempts: %w", maxRetry, lastErr)
}

func (s *service) send(ctx context.Context, n *Notification) error {
	// mock send — di production ini call email/sms/push provider
	switch n.Channel {
	case ChannelEmail:
		logger.Info(ctx, "sending EMAIL notification",
			zap.String("user_id", n.UserID),
			zap.String("order_id", n.OrderID),
		)
	case ChannelSMS:
		logger.Info(ctx, "sending SMS notification",
			zap.String("user_id", n.UserID),
			zap.String("order_id", n.OrderID),
		)
	case ChannelPush:
		logger.Info(ctx, "sending PUSH notification",
			zap.String("user_id", n.UserID),
			zap.String("order_id", n.OrderID),
		)
	default:
		return fmt.Errorf("unknown channel: %s", n.Channel)
	}

	return nil
}

// mock user preference — di production dari DB atau gRPC call ke user service
func (s *service) GetUserPreference(ctx context.Context, userID string) UserPreference {
	preferences := map[string]string{
		"user-1": ChannelEmail,
		"user-2": ChannelSMS,
		"user-3": ChannelPush,
	}

	channel, ok := preferences[userID]
	if !ok {
		channel = ChannelEmail // default
	}

	return UserPreference{UserID: userID, Channel: channel}
}
