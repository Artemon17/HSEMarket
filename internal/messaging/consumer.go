package messaging

import (
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
)

type PaymentResultEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  string `json:"amount"`
	Status  string `json:"status"`
}

func SubscribeOrderCreated(
	conn *nats.Conn,
	handler func(OrderCreatedEvent) error,
) (*nats.Subscription, error) {
	js, err := conn.JetStream()
	if err != nil {
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}

	return subscribeJSON(
		js,
		"orders.created",
		"payments-orders-v3",
		func(data []byte) error {
			var event OrderCreatedEvent
			if err := json.Unmarshal(data, &event); err != nil {
				return err
			}
			return handler(event)
		},
	)
}

func SubscribePaymentCompleted(
	conn *nats.Conn,
	handler func(PaymentResultEvent) error,
) (*nats.Subscription, error) {
	return subscribePaymentResult(
		conn,
		"payments.completed",
		"orders-payment-completed-v1",
		handler,
	)
}

func SubscribePaymentFailed(
	conn *nats.Conn,
	handler func(PaymentResultEvent) error,
) (*nats.Subscription, error) {
	return subscribePaymentResult(
		conn,
		"payments.failed",
		"orders-payment-failed-v1",
		handler,
	)
}

func subscribePaymentResult(
	conn *nats.Conn,
	subject string,
	durable string,
	handler func(PaymentResultEvent) error,
) (*nats.Subscription, error) {
	js, err := conn.JetStream()
	if err != nil {
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}

	return subscribeJSON(
		js,
		subject,
		durable,
		func(data []byte) error {
			var event PaymentResultEvent
			if err := json.Unmarshal(data, &event); err != nil {
				return err
			}
			return handler(event)
		},
	)
}

func subscribeJSON(
	js nats.JetStreamContext,
	subject string,
	durable string,
	handler func([]byte) error,
) (*nats.Subscription, error) {
	subscription, err := js.Subscribe(
		subject,
		func(msg *nats.Msg) {
			if err := handler(msg.Data); err != nil {
				log.Printf("handle message from %s: %v", subject, err)

				if nakErr := msg.Nak(); nakErr != nil {
					log.Printf("negative acknowledge message: %v", nakErr)
				}
				return
			}

			if err := msg.Ack(); err != nil {
				log.Printf("acknowledge message: %v", err)
			}
		},
		nats.Durable(durable),
		nats.ManualAck(),
		nats.AckWait(30*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("subscribe to %s: %w", subject, err)
	}

	return subscription, nil
}
