package payments

import (
	"testing"

	"github.com/Artemon17/HSEMarket/internal/messaging"
)

const (
	validOrderID       = "baa71c17-1b39-4159-b44d-21da0745b469"
	validPaymentUserID = "550e8400-e29b-41d4-a716-446655440000"
)

func TestValidateOrderEvent(t *testing.T) {
	tests := []struct {
		name    string
		event   messaging.OrderCreatedEvent
		wantErr bool
	}{
		{
			name: "valid event",
			event: messaging.OrderCreatedEvent{
				OrderID: validOrderID,
				UserID:  validPaymentUserID,
				Amount:  "100.00",
			},
		},
		{
			name: "invalid order ID",
			event: messaging.OrderCreatedEvent{
				OrderID: "invalid",
				UserID:  validPaymentUserID,
				Amount:  "100.00",
			},
			wantErr: true,
		},
		{
			name: "invalid user ID",
			event: messaging.OrderCreatedEvent{
				OrderID: validOrderID,
				UserID:  "invalid",
				Amount:  "100.00",
			},
			wantErr: true,
		},
		{
			name: "zero amount",
			event: messaging.OrderCreatedEvent{
				OrderID: validOrderID,
				UserID:  validPaymentUserID,
				Amount:  "0",
			},
			wantErr: true,
		},
		{
			name: "negative amount",
			event: messaging.OrderCreatedEvent{
				OrderID: validOrderID,
				UserID:  validPaymentUserID,
				Amount:  "-100",
			},
			wantErr: true,
		},
		{
			name: "invalid amount format",
			event: messaging.OrderCreatedEvent{
				OrderID: validOrderID,
				UserID:  validPaymentUserID,
				Amount:  "100.999",
			},
			wantErr: true,
		},
		{
			name: "empty amount",
			event: messaging.OrderCreatedEvent{
				OrderID: validOrderID,
				UserID:  validPaymentUserID,
				Amount:  "",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateOrderEvent(tt.event)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"validateOrderEvent() error = %v, wantErr %v",
					err,
					tt.wantErr,
				)
			}
		})
	}
}

func TestValidatePositiveAmount(t *testing.T) {
	tests := []struct {
		name    string
		amount  string
		wantErr bool
	}{
		{name: "integer", amount: "100"},
		{name: "decimal", amount: "100.50"},
		{name: "one decimal", amount: "10.5"},
		{name: "zero", amount: "0", wantErr: true},
		{name: "negative", amount: "-10", wantErr: true},
		{name: "too many decimals", amount: "10.999", wantErr: true},
		{name: "letters", amount: "abc", wantErr: true},
		{name: "empty", amount: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatePositiveAmount(tt.amount)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"validatePositiveAmount() error = %v, wantErr %v",
					err,
					tt.wantErr,
				)
			}
		})
	}
}
