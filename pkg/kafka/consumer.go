package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/pkg/logger"
)

type HandlerFunc func(ctx context.Context, value []byte) error

type Consumer struct {
	reader  *kafka.Reader
	handler HandlerFunc
}

func NewConsumer(broker, topic, groupID string, handler HandlerFunc) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{broker},
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	})

	return &Consumer{
		reader:  reader,
		handler: handler,
	}
}

func (c *Consumer) Start(ctx context.Context) error {
	for {
		// blocking — nunggu message baru
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			// context cancelled — graceful shutdown
			if ctx.Err() != nil {
				return nil
			}
			logger.Error(ctx, "failed to fetch message", zap.Error(err))
			continue
		}

		logger.Info(ctx, "message received",
			zap.String("topic", msg.Topic),
			zap.Int64("offset", msg.Offset),
			zap.ByteString("key", msg.Key),
		)

		// proses message
		if err := c.handler(ctx, msg.Value); err != nil {
			logger.Error(ctx, "failed to process message",
				zap.String("topic", msg.Topic),
				zap.Int64("offset", msg.Offset),
				zap.Error(err),
			)
			// jangan commit — message akan di-retry
			continue
		}

		// commit offset — tandain message udah diproses
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			logger.Error(ctx, "failed to commit message",
				zap.Int64("offset", msg.Offset),
				zap.Error(err),
			)
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

// helper — unmarshal message value ke struct
func Decode(value []byte, dest any) error {
	if err := json.Unmarshal(value, dest); err != nil {
		return fmt.Errorf("decode message: %w", err)
	}
	return nil
}
