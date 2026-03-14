package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/internal/notification"
	"github.com/EzraFathurrahman/notification-system/pkg/database"
	"github.com/EzraFathurrahman/notification-system/pkg/kafka"
	"github.com/EzraFathurrahman/notification-system/pkg/logger"
	"github.com/EzraFathurrahman/notification-system/pkg/metrics"
)

func main() {
	// 1. init logger
	if err := logger.Init("notification-service"); err != nil {
		panic(err)
	}
	defer logger.Sync()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 2. connect database
	db, err := database.NewPostgresDB(database.Config{
		Host:     getEnv("DB_HOST", "localhost"),
		Port:     getEnv("DB_PORT", "5432"),
		User:     getEnv("DB_USER", "ezra"),
		Password: getEnv("DB_PASSWORD", "password123"),
		DBName:   getEnv("DB_NAME", "notification_db"),
	})
	if err != nil {
		logger.Fatal(ctx, "failed to connect database", zap.Error(err))
	}
	defer db.Close()

	// 3. init kafka producer (buat DLQ)
	producer := kafka.NewProducer(getEnv("KAFKA_BROKER", "localhost:9092"))
	defer producer.Close()

	// 4. wire semua layer
	repo := notification.NewRepository(db)
	svc := notification.NewService(repo, producer)
	consumer := notification.NewConsumer(svc)

	// 5. init kafka consumer
	kafkaConsumer := kafka.NewConsumer(
		getEnv("KAFKA_BROKER", "localhost:9092"),
		"order.created",
		"notification-service-group",
		consumer.Handle,
	)
	defer kafkaConsumer.Close()

	// 6. metrics endpoint
	app := fiber.New()
	metrics.RegisterHandler(app)

	go func() {
		logger.Info(ctx, "notification service metrics starting", zap.String("port", "8081"))
		if err := app.Listen(":8081"); err != nil {
			logger.Fatal(ctx, "failed to start metrics server", zap.Error(err))
		}
	}()

	// 7. start consuming — ini blocking
	go func() {
		logger.Info(ctx, "notification service starting to consume",
			zap.String("topic", "order.created"),
		)
		if err := kafkaConsumer.Start(ctx); err != nil {
			logger.Fatal(ctx, "consumer error", zap.Error(err))
		}
	}()

	// 8. graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	<-quit

	logger.Info(ctx, "shutting down notification service...")
	cancel() // stop consumer

	if err := app.Shutdown(); err != nil {
		logger.Error(ctx, "error during shutdown", zap.Error(err))
	}

	logger.Info(ctx, "notification service stopped")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
