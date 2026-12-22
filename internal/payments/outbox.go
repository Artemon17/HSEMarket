package payments

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

type outboxEvent struct {
	ID        string
	EventType string
	Payload   []byte
}

func RunOutboxDispatcher(
	ctx context.Context,
	db *pgxpool.Pool,
	conn *nats.Conn,
) {
	js, err := conn.JetStream()
	if err != nil {
		log.Printf("create JetStream context: %v", err)
		return
	}

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	log.Println("Payments outbox dispatcher started")

	for {
		for {
			published, err := publishNextPaymentEvent(ctx, db, js)
			if err != nil {
				log.Printf("publish payment outbox event: %v", err)
				break
			}

			if !published {
				break
			}
		}

		select {
		case <-ctx.Done():
			log.Println("Payments outbox dispatcher stopped")
			return
		case <-ticker.C:
		}
	}
}

func publishNextPaymentEvent(
	ctx context.Context,
	db *pgxpool.Pool,
	js nats.JetStreamContext,
) (bool, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var event outboxEvent

	err = tx.QueryRow(ctx, `
		SELECT id, event_type, payload
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY created_at
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`).Scan(
		&event.ID,
		&event.EventType,
		&event.Payload,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	subject, err := paymentSubjectForEvent(event.EventType)
	if err != nil {
		return false, err
	}

	_, err = js.Publish(
		subject,
		event.Payload,
		nats.MsgId(event.ID),
	)
	if err != nil {
		return false, err
	}

	_, err = tx.Exec(ctx, `
		UPDATE outbox
		SET published_at = NOW(),
		    attempts = attempts + 1
		WHERE id = $1
	`, event.ID)
	if err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}

	log.Printf(
		"published payment event: id=%s type=%s subject=%s",
		event.ID,
		event.EventType,
		subject,
	)

	return true, nil
}

func paymentSubjectForEvent(eventType string) (string, error) {
	switch eventType {
	case "PaymentCompleted":
		return "payments.completed", nil
	case "PaymentFailed":
		return "payments.failed", nil
	default:
		return "", errors.New("unknown payment event type: " + eventType)
	}
}
