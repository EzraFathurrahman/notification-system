package order

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/stretchr/testify/assert"
)

func TestSave_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer db.Close()

	repo := NewRepository(db)
	ctx := context.Background()

	o := &Order{
		ID:             "order-123",
		UserID:         "user-456",
		Amount:         50000,
		Status:         "pending",
		IdempotencyKey: "idem-key-789",
		CreatedAt:      time.Now(),
	}

	mock.ExpectExec("INSERT INTO orders").
		WithArgs(o.ID, o.UserID, o.Amount, o.Status, o.IdempotencyKey, o.CreatedAt).
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = repo.Save(ctx, o)
	assert.NoError(t, err)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestFindByID_NotFound(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer db.Close()

	repo := NewRepository(db)
	ctx := context.Background()

	mock.ExpectQuery("SELECT (.+) FROM orders WHERE id").
		WithArgs("order-999").
		WillReturnRows(sqlmock.NewRows([]string{})) // empty rows = not found

	result, err := repo.FindByID(ctx, "order-999")
	assert.NoError(t, err)
	assert.Nil(t, result) // not found bukan error
	assert.NoError(t, mock.ExpectationsWereMet())
}
