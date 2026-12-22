package messaging

import (
	"fmt"

	"github.com/nats-io/nats.go"
)

const (
	OrdersStream   = "ORDERS"
	PaymentsStream = "PAYMENTS"
)

func EnsureOrdersStream(conn *nats.Conn) error {
	return ensureStream(conn, OrdersStream, []string{"orders.>"})
}

func EnsurePaymentsStream(conn *nats.Conn) error {
	return ensureStream(conn, PaymentsStream, []string{"payments.>"})
}

func ensureStream(
	conn *nats.Conn,
	name string,
	subjects []string,
) error {
	js, err := conn.JetStream()
	if err != nil {
		return fmt.Errorf("create JetStream context: %w", err)
	}

	_, err = js.StreamInfo(name)
	if err == nil {
		return nil
	}

	if err != nats.ErrStreamNotFound {
		return fmt.Errorf("get stream info for %s: %w", name, err)
	}

	_, err = js.AddStream(&nats.StreamConfig{
		Name:     name,
		Subjects: subjects,
		Storage:  nats.FileStorage,
	})
	if err != nil {
		return fmt.Errorf("create stream %s: %w", name, err)
	}

	return nil
}
