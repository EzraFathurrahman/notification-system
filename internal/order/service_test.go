package order_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/EzraFathurrahman/notification-system/internal/order"
)

// mock Repository
type mockRepository struct {
	mock.Mock
}

func (m *mockRepository) Save(ctx context.Context, o *order.Order) error {
	args := m.Called(ctx, o)
	return args.Error(0)
}

func (m *mockRepository) FindByID(ctx context.Context, id string) (*order.Order, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*order.Order), args.Error(1)
}

func (m *mockRepository) FindByIdempotencyKey(ctx context.Context, key string) (*order.Order, error) {
	args := m.Called(ctx, key)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*order.Order), args.Error(1)
}

func TestCreateOrder_Success(t *testing.T) {
	repo := new(mockRepository)
	ctx := context.Background()

	req := order.CreateOrderRequest{
		UserID:         "user-123",
		Amount:         50000,
		IdempotencyKey: "idem-key-001",
	}

	// idempotency check → not found
	repo.On("FindByIdempotencyKey", ctx, req.IdempotencyKey).Return(nil, nil)
	// save → success
	repo.On("Save", ctx, mock.AnythingOfType("*order.Order")).Return(nil)

	// note: cache & producer kita skip di test ini — fokus ke business logic
	// nanti bisa tambah mock redis & kafka kalau mau coverage lebih tinggi
	svc := order.NewService(repo, nil, nil)
	result, err := svc.CreateOrder(ctx, req)

	assert.NoError(t, err)
	assert.NotEmpty(t, result.ID)
	assert.Equal(t, "pending", result.Status)
	repo.AssertExpectations(t)
}

func TestCreateOrder_Duplicate(t *testing.T) {
	repo := new(mockRepository)
	ctx := context.Background()

	req := order.CreateOrderRequest{
		UserID:         "user-123",
		Amount:         50000,
		IdempotencyKey: "idem-key-001",
	}

	existing := &order.Order{ID: "order-existing", Status: "pending"}
	repo.On("FindByIdempotencyKey", ctx, req.IdempotencyKey).Return(existing, nil)

	svc := order.NewService(repo, nil, nil)
	result, err := svc.CreateOrder(ctx, req)

	assert.NoError(t, err)
	assert.Equal(t, "order-existing", result.ID) // return existing, bukan buat baru
	repo.AssertExpectations(t)
}

func TestCreateOrder_ValidationError(t *testing.T) {
	repo := new(mockRepository)
	ctx := context.Background()

	// amount <= 0
	req := order.CreateOrderRequest{
		UserID:         "user-123",
		Amount:         -100,
		IdempotencyKey: "idem-key-001",
	}

	svc := order.NewService(repo, nil, nil)
	result, err := svc.CreateOrder(ctx, req)

	assert.Error(t, err)
	assert.Nil(t, result)
}
