package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrInvalidOrder  = errors.New("invalid order")
	ErrOrderNotFound = errors.New("order not found")
)

var (
	uuidPattern   = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	amountPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]{1,2})?$`)
)

type Repository struct {
	db *pgxpool.Pool
}

type CreateOrderParams struct {
	UserID string `json:"user_id"`
	Amount string `json:"amount"`
}

type OrderCreatedEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  string `json:"amount"`
}

type Order struct {
	ID     string `json:"id"`
	UserID string `json:"user_id"`
	Amount string `json:"amount"`
	Status string `json:"status"`
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

func ValidateUserID(userID string) error {
	if !uuidPattern.MatchString(userID) {
		return fmt.Errorf("%w: user_id must be a valid UUID", ErrInvalidOrder)
	}

	return nil
}

func ValidateCreateOrderParams(params CreateOrderParams) error {
	if err := ValidateUserID(params.UserID); err != nil {
		return err
	}

	if !amountPattern.MatchString(params.Amount) {
		return fmt.Errorf(
			"%w: amount must be a positive number with up to 2 decimal places",
			ErrInvalidOrder,
		)
	}

	amount, ok := new(big.Rat).SetString(params.Amount)
	if !ok || amount.Sign() <= 0 {
		return fmt.Errorf("%w: amount must be greater than zero", ErrInvalidOrder)
	}

	return nil
}

func (r *Repository) Create(
	ctx context.Context,
	params CreateOrderParams,
) (*Order, error) {
	if err := ValidateCreateOrderParams(params); err != nil {
		return nil, err
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var order Order

	err = tx.QueryRow(ctx, `
		INSERT INTO orders (user_id, amount)
		VALUES ($1, $2)
		RETURNING id, user_id, amount, status
	`, params.UserID, params.Amount).Scan(
		&order.ID,
		&order.UserID,
		&order.Amount,
		&order.Status,
	)
	if err != nil {
		return nil, fmt.Errorf("insert order: %w", err)
	}

	event := OrderCreatedEvent{
		OrderID: order.ID,
		UserID:  order.UserID,
		Amount:  order.Amount,
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (aggregate_id, event_type, payload)
		VALUES ($1, $2, $3)
	`, order.ID, "OrderCreated", payload)
	if err != nil {
		return nil, fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return &order, nil
}

func (r *Repository) UpdateStatus(
	ctx context.Context,
	orderID string,
	status string,
) (bool, error) {
	if status != "paid" && status != "failed" {
		return false, fmt.Errorf("invalid order status: %s", status)
	}

	result, err := r.db.Exec(ctx, `
		UPDATE orders
		SET status = $2,
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'pending'
	`, orderID, status)
	if err != nil {
		return false, fmt.Errorf("update order status: %w", err)
	}

	return result.RowsAffected() > 0, nil
}

func (r *Repository) List(
	ctx context.Context,
	userID string,
) ([]Order, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}

	rows, err := r.db.Query(ctx, `
		SELECT id, user_id, amount, status
		FROM orders
		WHERE user_id = $1
		ORDER BY created_at DESC
	`, userID)
	if err != nil {
		return nil, fmt.Errorf("query orders: %w", err)
	}
	defer rows.Close()

	result := make([]Order, 0)

	for rows.Next() {
		var order Order

		if err := rows.Scan(
			&order.ID,
			&order.UserID,
			&order.Amount,
			&order.Status,
		); err != nil {
			return nil, fmt.Errorf("scan order: %w", err)
		}

		result = append(result, order)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate orders: %w", err)
	}

	return result, nil
}

func (r *Repository) Get(
	ctx context.Context,
	userID string,
	orderID string,
) (*Order, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}

	if !uuidPattern.MatchString(orderID) {
		return nil, fmt.Errorf("%w: order_id must be a valid UUID", ErrInvalidOrder)
	}

	var order Order

	err := r.db.QueryRow(ctx, `
		SELECT id, user_id, amount, status
		FROM orders
		WHERE id = $1 AND user_id = $2
	`, orderID, userID).Scan(
		&order.ID,
		&order.UserID,
		&order.Amount,
		&order.Status,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrOrderNotFound
		}

		return nil, fmt.Errorf("get order: %w", err)
	}

	return &order, nil
}
