package logger

import (
	"context"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type contextKey string

const traceIDKey contextKey = "trace_id"

var log *zap.Logger

func Init(serviceName string) error {
	cfg := zap.NewProductionConfig()
	cfg.EncoderConfig.TimeKey = "timestamp"
	cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder

	var err error
	log, err = cfg.Build(
		zap.Fields(zap.String("service", serviceName)),
	)
	if err != nil {
		return err
	}

	return nil
}

// Sync flushes any buffered log entries — panggil ini di main.go sebelum service shutdown
func Sync() {
	_ = log.Sync()
}

func Info(ctx context.Context, msg string, fields ...zap.Field) {
	fields = append(fields, traceField(ctx))
	log.Info(msg, fields...)
}

func Error(ctx context.Context, msg string, fields ...zap.Field) {
	fields = append(fields, traceField(ctx))
	log.Error(msg, fields...)
}

func Warn(ctx context.Context, msg string, fields ...zap.Field) {
	fields = append(fields, traceField(ctx))
	log.Warn(msg, fields...)
}

func Fatal(ctx context.Context, msg string, fields ...zap.Field) {
	fields = append(fields, traceField(ctx))
	log.Fatal(msg, fields...)
}

func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey, traceID)
}

func traceField(ctx context.Context) zap.Field {
	traceID, _ := ctx.Value(traceIDKey).(string)
	return zap.String("trace_id", traceID)
}
