package payments

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrAccountNotFound = errors.New("account not found")
	ErrInvalidAmount   = errors.New("invalid amount")
)

var amountPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]{1,2})?$`)

type Account struct {
	UserID   string `json:"user_id"`
	Balance  string `json:"balance"`
	Currency string `json:"currency"`
}

type CreateAccountParams struct {
	UserID string `json:"user_id"`
}

type DepositParams struct {
	UserID string `json:"user_id"`
	Amount string `json:"amount"`
}

type AccountRepository struct {
	db *pgxpool.Pool
}

func NewAccountRepository(db *pgxpool.Pool) *AccountRepository {
	return &AccountRepository{db: db}
}

func (r *AccountRepository) Create(
	ctx context.Context,
	params CreateAccountParams,
) (*Account, error) {
	var account Account

	err := r.db.QueryRow(ctx, `
		INSERT INTO accounts (user_id)
		VALUES ($1)
		RETURNING user_id, balance, currency
	`, params.UserID).Scan(
		&account.UserID,
		&account.Balance,
		&account.Currency,
	)
	if err != nil {
		return nil, fmt.Errorf("create account: %w", err)
	}

	return &account, nil
}

func (r *AccountRepository) Deposit(
	ctx context.Context,
	params DepositParams,
) (*Account, error) {
	if err := validatePositiveAmount(params.Amount); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidAmount, err)
	}

	var account Account

	err := r.db.QueryRow(ctx, `
		UPDATE accounts
		SET balance = balance + $2::numeric,
		    updated_at = NOW()
		WHERE user_id = $1
		RETURNING user_id, balance, currency
	`, params.UserID, params.Amount).Scan(
		&account.UserID,
		&account.Balance,
		&account.Currency,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrAccountNotFound
		}
		return nil, fmt.Errorf("deposit: %w", err)
	}

	return &account, nil
}

func (r *AccountRepository) Get(
	ctx context.Context,
	userID string,
) (*Account, error) {
	var account Account

	err := r.db.QueryRow(ctx, `
		SELECT user_id, balance, currency
		FROM accounts
		WHERE user_id = $1
	`, userID).Scan(
		&account.UserID,
		&account.Balance,
		&account.Currency,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrAccountNotFound
		}
		return nil, fmt.Errorf("get account: %w", err)
	}

	return &account, nil
}

func validatePositiveAmount(amount string) error {
	if !amountPattern.MatchString(amount) {
		return fmt.Errorf("amount must be a positive number with up to 2 decimal places")
	}

	value, ok := new(big.Rat).SetString(amount)
	if !ok || value.Sign() <= 0 {
		return fmt.Errorf("amount must be greater than zero")
	}

	return nil
}
