package notification

import (
	"context"

	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/pkg/kafka"
	"github.com/EzraFathurrahman/notification-system/pkg/logger"
)

type Consumer struct {
	service Service
}

func NewConsumer(service Service) *Consumer {
	return &Consumer{service: service}
}

// Handle dipanggil oleh kafka.Consumer setiap ada message baru
func (c *Consumer) Handle(ctx context.Context, value []byte) error {
	// decode message ke event struct
	var event OrderCreatedEvent
	if err := kafka.Decode(value, &event); err != nil {
		// message corrupt — jangan retry, langsung skip
		logger.Error(ctx, "failed to decode order created event",
			zap.Error(err),
			zap.ByteString("raw_value", value),
		)
		return nil // return nil biar offset di-commit, skip message ini
	}

	logger.Info(ctx, "processing order created event",
		zap.String("order_id", event.OrderID),
		zap.String("user_id", event.UserID),
	)

	// delegate ke service
	if err := c.service.ProcessOrderCreated(ctx, event); err != nil {
		logger.Error(ctx, "failed to process order created event",
			zap.String("order_id", event.OrderID),
			zap.Error(err),
		)
		return err // return error → offset tidak di-commit → retry
	}

	return nil
}
