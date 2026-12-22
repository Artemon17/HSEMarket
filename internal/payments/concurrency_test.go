package payments

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Artemon17/HSEMarket/internal/messaging"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConcurrentPayments(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping test database: %v", err)
	}

	userID := newTestUUID(t)

	_, err = pool.Exec(ctx, `
		INSERT INTO accounts (user_id, balance)
		VALUES ($1, 1000.00)
	`, userID)
	if err != nil {
		t.Fatalf("create test account: %v", err)
	}

	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cleanupCancel()

		_, _ = pool.Exec(cleanupCtx, `
			DELETE FROM outbox
			WHERE payload->>'user_id' = $1
		`, userID)

		_, _ = pool.Exec(cleanupCtx, `
			DELETE FROM inbox
			WHERE message_id IN (
				SELECT order_id FROM payments WHERE user_id = $1
			)
		`, userID)

		_, _ = pool.Exec(cleanupCtx, `
			DELETE FROM payments WHERE user_id = $1
		`, userID)

		_, _ = pool.Exec(cleanupCtx, `
			DELETE FROM accounts WHERE user_id = $1
		`, userID)
	}()

	const (
		requestCount = 20
		amount       = "100.00"
	)

	repository := NewRepository(pool)

	var wg sync.WaitGroup
	errorsCh := make(chan error, requestCount)

	for i := 0; i < requestCount; i++ {
		orderID := newTestUUID(t)

		wg.Add(1)

		go func(orderID string) {
			defer wg.Done()

			_, err := repository.ProcessOrderCreated(ctx, messaging.OrderCreatedEvent{
				OrderID: orderID,
				UserID:  userID,
				Amount:  amount,
			})
			if err != nil {
				errorsCh <- fmt.Errorf("process order %s: %w", orderID, err)
			}
		}(orderID)
	}

	wg.Wait()
	close(errorsCh)

	for err := range errorsCh {
		t.Error(err)
	}

	var balance string
	err = pool.QueryRow(ctx, `
		SELECT balance::text
		FROM accounts
		WHERE user_id = $1
	`, userID).Scan(&balance)
	if err != nil {
		t.Fatalf("get final balance: %v", err)
	}

	if balance != "0.00" {
		t.Errorf("expected balance 0.00, got %s", balance)
	}

	var succeeded, failed int

	err = pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE status = 'succeeded'),
			COUNT(*) FILTER (WHERE status = 'failed')
		FROM payments
		WHERE user_id = $1
	`, userID).Scan(&succeeded, &failed)
	if err != nil {
		t.Fatalf("count payments: %v", err)
	}

	if succeeded != 10 {
		t.Errorf("expected 10 succeeded payments, got %d", succeeded)
	}

	if failed != 10 {
		t.Errorf("expected 10 failed payments, got %d", failed)
	}
}

func newTestUUID(t *testing.T) string {
	t.Helper()

	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		t.Fatalf("generate UUID: %v", err)
	}

	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80

	return fmt.Sprintf(
		"%x-%x-%x-%x-%x",
		value[0:4],
		value[4:6],
		value[6:8],
		value[8:10],
		value[10:16],
	)
}
