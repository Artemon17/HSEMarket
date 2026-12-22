package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Artemon17/HSEMarket/internal/database"
	"github.com/Artemon17/HSEMarket/internal/messaging"
	"github.com/Artemon17/HSEMarket/internal/payments"
	"github.com/jackc/pgx/v5/pgconn"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}

	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		log.Fatal("NATS_URL is required")
	}

	ctx, cancel := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer cancel()

	startupCtx, startupCancel := context.WithTimeout(
		ctx,
		5*time.Second,
	)

	pool, err := database.NewPostgresPool(startupCtx, databaseURL)
	startupCancel()

	if err != nil {
		log.Fatalf("connect to database: %v", err)
	}
	defer pool.Close()

	natsConn, err := messaging.NewNATSConnection(natsURL)
	if err != nil {
		log.Fatalf("connect to NATS: %v", err)
	}
	defer natsConn.Close()

	if err := messaging.EnsureOrdersStream(natsConn); err != nil {
		log.Fatalf("initialize orders stream: %v", err)
	}

	if err := messaging.EnsurePaymentsStream(natsConn); err != nil {
		log.Fatalf("initialize payments stream: %v", err)
	}

	log.Println("NATS streams ORDERS and PAYMENTS are ready")

	paymentRepository := payments.NewRepository(pool)
	accountRepository := payments.NewAccountRepository(pool)

	go payments.RunOutboxDispatcher(ctx, pool, natsConn)

	subscription, err := messaging.SubscribeOrderCreated(
		natsConn,
		func(event messaging.OrderCreatedEvent) error {
			handlerCtx, handlerCancel := context.WithTimeout(
				ctx,
				10*time.Second,
			)
			defer handlerCancel()

			processed, err := paymentRepository.ProcessOrderCreated(
				handlerCtx,
				event,
			)
			if err != nil {
				return err
			}

			if !processed {
				log.Printf(
					"duplicate order event skipped: order_id=%s",
					event.OrderID,
				)
				return nil
			}

			log.Printf(
				"processed OrderCreated: order_id=%s user_id=%s amount=%s",
				event.OrderID,
				event.UserID,
				event.Amount,
			)

			return nil
		},
	)
	if err != nil {
		log.Fatalf("subscribe to order events: %v", err)
	}
	defer subscription.Unsubscribe()

	log.Println("subscribed to orders.created")

	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "Payments Service")
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	})

	mux.HandleFunc("/accounts", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var params payments.CreateAccountParams

		if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}

		if !isUUID(params.UserID) {
			http.Error(w, "invalid user_id", http.StatusBadRequest)
			return
		}

		requestCtx, requestCancel := context.WithTimeout(
			r.Context(),
			5*time.Second,
		)
		defer requestCancel()

		account, err := accountRepository.Create(requestCtx, params)
		if err != nil {
			log.Printf("create account: %v", err)

			if isUniqueViolation(err) {
				http.Error(w, "account already exists", http.StatusConflict)
				return
			}

			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}

		writeJSON(w, http.StatusCreated, account)
	})

	mux.HandleFunc("/accounts/deposit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var params payments.DepositParams

		if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}

		if !isUUID(params.UserID) {
			http.Error(w, "invalid user_id", http.StatusBadRequest)
			return
		}

		if strings.TrimSpace(params.Amount) == "" {
			http.Error(w, "amount is required", http.StatusBadRequest)
			return
		}

		requestCtx, requestCancel := context.WithTimeout(
			r.Context(),
			5*time.Second,
		)
		defer requestCancel()

		account, err := accountRepository.Deposit(requestCtx, params)
		if err != nil {
			log.Printf("deposit: %v", err)

			switch {
			case errors.Is(err, payments.ErrAccountNotFound):
				http.Error(w, "account not found", http.StatusNotFound)

			case errors.Is(err, payments.ErrInvalidAmount):
				http.Error(w, err.Error(), http.StatusBadRequest)

			default:
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}

			return
		}

		writeJSON(w, http.StatusOK, account)
	})

	mux.HandleFunc("/accounts/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		userID := strings.TrimPrefix(r.URL.Path, "/accounts/")
		if !isUUID(userID) {
			http.Error(w, "invalid user_id", http.StatusBadRequest)
			return
		}

		requestCtx, requestCancel := context.WithTimeout(
			r.Context(),
			5*time.Second,
		)
		defer requestCancel()

		account, err := accountRepository.Get(requestCtx, userID)
		if err != nil {
			log.Printf("get account: %v", err)

			if errors.Is(err, payments.ErrAccountNotFound) {
				http.Error(w, "account not found", http.StatusNotFound)
				return
			}

			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}

		writeJSON(w, http.StatusOK, account)
	})

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Payments Service starting on port %s", port)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("server stopped: %v", err)
		}
	case <-ctx.Done():
		log.Println("shutting down Payments Service")

		shutdownCtx, shutdownCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer shutdownCancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("HTTP server shutdown: %v", err)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("encode JSON response: %v", err)
	}
}

func isUUID(value string) bool {
	if len(value) != 36 {
		return false
	}

	for i, char := range value {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if char != '-' {
				return false
			}
			continue
		}

		if !((char >= '0' && char <= '9') ||
			(char >= 'a' && char <= 'f') ||
			(char >= 'A' && char <= 'F')) {
			return false
		}
	}

	return true
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
