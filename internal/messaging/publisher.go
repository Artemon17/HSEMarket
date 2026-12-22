package messaging

import (
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go"
)

type OrderCreatedEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  string `json:"amount"`
}

func PublishOrderCreated(conn *nats.Conn, event OrderCreatedEvent) error {
	js, err := conn.JetStream()
	if err != nil {
		return fmt.Errorf("create JetStream context: %w", err)
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	_, err = js.Publish("orders.created", payload)
	if err != nil {
		return fmt.Errorf("publish order created event: %w", err)
	}

	return nil
}
