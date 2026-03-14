package order

import (
	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/EzraFathurrahman/notification-system/pkg/logger"
)

type Handler struct {
	service Service
}

func NewHandler(service Service) *Handler {
	return &Handler{service: service}
}

func (h *Handler) RegisterRoutes(app *fiber.App) {
	api := app.Group("/api/v1")
	api.Post("/orders", h.CreateOrder)
	api.Get("/orders/:id", h.GetOrder)
}

func (h *Handler) CreateOrder(c *fiber.Ctx) error {
	// inject trace_id per request — buat track satu request across services
	traceID := uuid.New().String()
	ctx := logger.WithTraceID(c.Context(), traceID)

	var req CreateOrderRequest
	if err := c.BodyParser(&req); err != nil {
		logger.Warn(ctx, "failed to parse request body", zap.Error(err))
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid request body",
		})
	}

	result, err := h.service.CreateOrder(ctx, req)
	if err != nil {
		logger.Error(ctx, "failed to create order", zap.Error(err))
		// cek apakah error dari validasi atau internal
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "internal server error",
		})
	}

	return c.Status(fiber.StatusCreated).JSON(fiber.Map{
		"data":     result,
		"trace_id": traceID,
	})
}

func (h *Handler) GetOrder(c *fiber.Ctx) error {
	traceID := uuid.New().String()
	ctx := logger.WithTraceID(c.Context(), traceID)

	id := c.Params("id")
	if id == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "id is required",
		})
	}

	order, err := h.service.GetOrder(ctx, id)
	if err != nil {
		logger.Error(ctx, "failed to get order",
			zap.String("order_id", id),
			zap.Error(err),
		)
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "internal server error",
		})
	}
	if order == nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "order not found",
		})
	}

	return c.JSON(fiber.Map{
		"data":     order,
		"trace_id": traceID,
	})
}
