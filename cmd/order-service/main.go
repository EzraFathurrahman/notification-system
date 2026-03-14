package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/internal/order"
	"github.com/EzraFathurrahman/notification-system/pkg/cache"
	"github.com/EzraFathurrahman/notification-system/pkg/database"
	"github.com/EzraFathurrahman/notification-system/pkg/kafka"
	"github.com/EzraFathurrahman/notification-system/pkg/logger"
	"github.com/EzraFathurrahman/notification-system/pkg/metrics"
)

func main() {
	// 1. init logger
	if err := logger.Init("order-service"); err != nil {
		panic(err)
	}
	defer logger.Sync()

	ctx := context.Background()

	// 2. connect database + auto migrate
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

	// 3. connect redis
	redisClient, err := cache.NewRedisClient(getEnv("REDIS_HOST", "localhost:6379"))
	if err != nil {
		logger.Fatal(ctx, "failed to connect redis", zap.Error(err))
	}

	// 4. init kafka producer
	producer := kafka.NewProducer(getEnv("KAFKA_BROKER", "localhost:9092"))
	defer producer.Close()

	// 5. wire semua layer
	repo := order.NewRepository(db)
	svc := order.NewService(repo, redisClient, producer)
	handler := order.NewHandler(svc)

	// 6. init fiber
	app := fiber.New(fiber.Config{
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	})
	app.Use(metrics.Middleware())

	// 7. register routes
	handler.RegisterRoutes(app)
	metrics.RegisterHandler(app)

	// 8. metrics endpoint untuk Prometheus
	metrics.RegisterHandler(app)

	// 9. graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	go func() {
		logger.Info(ctx, "order service starting", zap.String("port", "8080"))
		if err := app.Listen(":8080"); err != nil {
			logger.Fatal(ctx, "failed to start server", zap.Error(err))
		}
	}()

	// block sampai ada signal shutdown
	<-quit
	logger.Info(ctx, "shutting down order service...")

	if err := app.Shutdown(); err != nil {
		logger.Error(ctx, "error during shutdown", zap.Error(err))
	}

	logger.Info(ctx, "order service stopped")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
