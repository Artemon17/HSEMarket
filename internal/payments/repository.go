package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"

	"github.com/Artemon17/HSEMarket/internal/messaging"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var uuidPattern = regexp.MustCompile(
	`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`,
)

type Repository struct {
	db *pgxpool.Pool
}

type PaymentResult struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  string `json:"amount"`
	Status  string `json:"status"`
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

func validateOrderEvent(event messaging.OrderCreatedEvent) error {
	if !uuidPattern.MatchString(event.OrderID) {
		return errors.New("invalid order_id")
	}

	if !uuidPattern.MatchString(event.UserID) {
		return errors.New("invalid user_id")
	}

	if !amountPattern.MatchString(event.Amount) {
		return errors.New("invalid amount format")
	}

	amount, ok := new(big.Rat).SetString(event.Amount)
	if !ok || amount.Sign() <= 0 {
		return errors.New("amount must be greater than zero")
	}

	return nil
}

func (r *Repository) ProcessOrderCreated(
	ctx context.Context,
	event messaging.OrderCreatedEvent,
) (bool, error) {
	if err := validateOrderEvent(event); err != nil {
		return false, fmt.Errorf("validate order event: %w", err)
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var messageID string

	// One OrderCreated event is expected for each order.
	// The order ID is used as the idempotency key.
	err = tx.QueryRow(ctx, `
		INSERT INTO inbox (message_id)
		VALUES ($1)
		ON CONFLICT (message_id) DO NOTHING
		RETURNING message_id
	`, event.OrderID).Scan(&messageID)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("insert inbox message: %w", err)
	}

	var balance string

	err = tx.QueryRow(ctx, `
		UPDATE accounts
		SET balance = balance - $2::numeric,
		    updated_at = NOW()
		WHERE user_id = $1
		  AND balance >= $2::numeric
		RETURNING balance
	`, event.UserID, event.Amount).Scan(&balance)

	status := "succeeded"

	if errors.Is(err, pgx.ErrNoRows) {
		status = "failed"
	} else if err != nil {
		return false, fmt.Errorf("update account balance: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO payments (order_id, user_id, amount, status)
		VALUES ($1, $2, $3::numeric, $4)
	`, event.OrderID, event.UserID, event.Amount, status)
	if err != nil {
		return false, fmt.Errorf("insert payment: %w", err)
	}

	result := PaymentResult{
		OrderID: event.OrderID,
		UserID:  event.UserID,
		Amount:  event.Amount,
		Status:  status,
	}

	payload, err := json.Marshal(result)
	if err != nil {
		return false, fmt.Errorf("marshal payment result: %w", err)
	}

	eventType := "PaymentCompleted"
	if status == "failed" {
		eventType = "PaymentFailed"
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (event_type, payload)
		VALUES ($1, $2)
	`, eventType, payload)
	if err != nil {
		return false, fmt.Errorf("insert payment outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit transaction: %w", err)
	}

	return true, nil
}
