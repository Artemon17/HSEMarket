package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Artemon17/HSEMarket/internal/database"
	"github.com/Artemon17/HSEMarket/internal/messaging"
	"github.com/Artemon17/HSEMarket/internal/orders"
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

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	startupCtx, startupCancel := context.WithTimeout(ctx, 5*time.Second)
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

	repository := orders.NewRepository(pool)

	go orders.RunOutboxDispatcher(ctx, pool, natsConn)

	handlePaymentResult := func(
		status string,
		event messaging.PaymentResultEvent,
	) error {
		handlerCtx, handlerCancel := context.WithTimeout(ctx, 10*time.Second)
		defer handlerCancel()

		updated, err := repository.UpdateStatus(
			handlerCtx,
			event.OrderID,
			status,
		)
		if err != nil {
			return err
		}

		if !updated {
			log.Printf(
				"order status unchanged: order_id=%s target_status=%s",
				event.OrderID,
				status,
			)
			return nil
		}

		log.Printf(
			"order status updated: order_id=%s status=%s",
			event.OrderID,
			status,
		)

		return nil
	}

	completedSubscription, err := messaging.SubscribePaymentCompleted(
		natsConn,
		func(event messaging.PaymentResultEvent) error {
			return handlePaymentResult("paid", event)
		},
	)
	if err != nil {
		log.Fatalf("subscribe to completed payments: %v", err)
	}
	defer completedSubscription.Unsubscribe()

	failedSubscription, err := messaging.SubscribePaymentFailed(
		natsConn,
		func(event messaging.PaymentResultEvent) error {
			return handlePaymentResult("failed", event)
		},
	)
	if err != nil {
		log.Fatalf("subscribe to failed payments: %v", err)
	}
	defer failedSubscription.Unsubscribe()

	log.Println("subscribed to payments.completed and payments.failed")

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	})

	mux.HandleFunc("/orders", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

			var params orders.CreateOrderParams
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()

			if err := decoder.Decode(&params); err != nil {
				http.Error(w, "invalid request body", http.StatusBadRequest)
				return
			}

			if err := ensureJSONEnd(decoder); err != nil {
				http.Error(w, "request must contain one JSON object", http.StatusBadRequest)
				return
			}

			if err := orders.ValidateCreateOrderParams(params); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			requestCtx, requestCancel := context.WithTimeout(
				r.Context(),
				5*time.Second,
			)
			defer requestCancel()

			order, err := repository.Create(requestCtx, params)
			if err != nil {
				log.Printf("create order: %v", err)
				http.Error(w, "failed to create order", http.StatusInternalServerError)
				return
			}

			writeJSON(w, http.StatusCreated, order)

		case http.MethodGet:
			userID := r.URL.Query().Get("user_id")

			if err := orders.ValidateUserID(userID); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			requestCtx, requestCancel := context.WithTimeout(
				r.Context(),
				5*time.Second,
			)
			defer requestCancel()

			result, err := repository.List(requestCtx, userID)
			if err != nil {
				log.Printf("list orders: %v", err)
				http.Error(w, "failed to get orders", http.StatusInternalServerError)
				return
			}

			writeJSON(w, http.StatusOK, result)

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/orders/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		orderID := strings.TrimPrefix(r.URL.Path, "/orders/")
		userID := r.URL.Query().Get("user_id")

		if strings.Contains(orderID, "/") || orderID == "" {
			http.Error(w, "invalid order_id", http.StatusBadRequest)
			return
		}

		if err := orders.ValidateUserID(userID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		requestCtx, requestCancel := context.WithTimeout(
			r.Context(),
			5*time.Second,
		)
		defer requestCancel()

		order, err := repository.Get(requestCtx, userID, orderID)
		if err != nil {
			if errors.Is(err, orders.ErrInvalidOrder) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			if errors.Is(err, orders.ErrOrderNotFound) {
				http.Error(w, "order not found", http.StatusNotFound)
				return
			}

			log.Printf("get order: %v", err)
			http.Error(w, "failed to get order", http.StatusInternalServerError)
			return
		}

		writeJSON(w, http.StatusOK, order)
	})

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("Orders Service starting on port %s", port)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("server stopped: %v", err)
		}
	case <-ctx.Done():
		log.Println("Shutting down Orders Service")

		shutdownCtx, shutdownCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer shutdownCancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("server shutdown: %v", err)
		}
	}
}

func ensureJSONEnd(decoder *json.Decoder) error {
	var extra any

	err := decoder.Decode(&extra)
	if !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after JSON object")
	}

	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("encode JSON response: %v", err)
	}
}
