package orders

import (
	"errors"
	"testing"
)

const validUserID = "550e8400-e29b-41d4-a716-446655440000"

func TestValidateUserID(t *testing.T) {
	tests := []struct {
		name    string
		userID  string
		wantErr bool
	}{
		{
			name:    "valid UUID",
			userID:  validUserID,
			wantErr: false,
		},
		{
			name:    "empty UUID",
			userID:  "",
			wantErr: true,
		},
		{
			name:    "invalid UUID",
			userID:  "invalid",
			wantErr: true,
		},
		{
			name:    "short UUID",
			userID:  "550e8400-e29b-41d4-a716",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateUserID(tt.userID)

			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateUserID() error = %v, wantErr %v", err, tt.wantErr)
			}

			if tt.wantErr && !errors.Is(err, ErrInvalidOrder) {
				t.Fatalf("expected ErrInvalidOrder, got %v", err)
			}
		})
	}
}

func TestValidateCreateOrderParams(t *testing.T) {
	tests := []struct {
		name    string
		params  CreateOrderParams
		wantErr bool
	}{
		{
			name: "valid integer amount",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "100",
			},
		},
		{
			name: "valid decimal amount",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "100.50",
			},
		},
		{
			name: "valid amount with one decimal",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "10.5",
			},
		},
		{
			name: "zero amount",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "0",
			},
			wantErr: true,
		},
		{
			name: "negative amount",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "-100",
			},
			wantErr: true,
		},
		{
			name: "too many decimal places",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "10.999",
			},
			wantErr: true,
		},
		{
			name: "invalid amount",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "abc",
			},
			wantErr: true,
		},
		{
			name: "empty amount",
			params: CreateOrderParams{
				UserID: validUserID,
				Amount: "",
			},
			wantErr: true,
		},
		{
			name: "invalid user ID",
			params: CreateOrderParams{
				UserID: "invalid",
				Amount: "100",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateCreateOrderParams(tt.params)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"ValidateCreateOrderParams() error = %v, wantErr %v",
					err,
					tt.wantErr,
				)
			}

			if tt.wantErr && !errors.Is(err, ErrInvalidOrder) {
				t.Fatalf("expected ErrInvalidOrder, got %v", err)
			}
		})
	}
}
