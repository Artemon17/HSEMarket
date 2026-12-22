package messaging

import (
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

func NewNATSConnection(url string) (*nats.Conn, error) {
	conn, err := nats.Connect(
		url,
		nats.Name("HSEMarket"),
		nats.Timeout(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}

	return conn, nil
}
