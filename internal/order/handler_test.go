package order_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/EzraFathurrahman/notification-system/internal/order"
)

// mock Service
type mockService struct {
	mock.Mock
}

func (m *mockService) CreateOrder(ctx context.Context, req order.CreateOrderRequest) (*order.CreateOrderResponse, error) {
	args := m.Called(ctx, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*order.CreateOrderResponse), args.Error(1)
}

func (m *mockService) GetOrder(ctx context.Context, id string) (*order.Order, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*order.Order), args.Error(1)
}

func TestCreateOrderHandler_Success(t *testing.T) {
	svc := new(mockService)
	handler := order.NewHandler(svc)

	app := fiber.New()
	handler.RegisterRoutes(app)

	reqBody := order.CreateOrderRequest{
		UserID:         "user-123",
		Amount:         50000,
		IdempotencyKey: "idem-key-001",
	}

	svc.On("CreateOrder", mock.Anything, reqBody).
		Return(&order.CreateOrderResponse{ID: "order-123", Status: "pending"}, nil)

	body, _ := json.Marshal(reqBody)
	req := httptest.NewRequest("POST", "/api/v1/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	assert.NoError(t, err)
	assert.Equal(t, fiber.StatusCreated, resp.StatusCode)
	svc.AssertExpectations(t)
}

func TestGetOrderHandler_NotFound(t *testing.T) {
	svc := new(mockService)
	handler := order.NewHandler(svc)

	app := fiber.New()
	handler.RegisterRoutes(app)

	svc.On("GetOrder", mock.Anything, "order-999").
		Return(nil, nil)

	req := httptest.NewRequest("GET", "/api/v1/orders/order-999", nil)
	resp, err := app.Test(req)

	assert.NoError(t, err)
	assert.Equal(t, fiber.StatusNotFound, resp.StatusCode)
	svc.AssertExpectations(t)
}
