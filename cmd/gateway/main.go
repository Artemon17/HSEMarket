package main

import (
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"time"
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	ordersURL := os.Getenv("ORDERS_URL")
	if ordersURL == "" {
		log.Fatal("ORDERS_URL is required")
	}

	paymentsURL := os.Getenv("PAYMENTS_URL")
	if paymentsURL == "" {
		log.Fatal("PAYMENTS_URL is required")
	}

	ordersProxy := newReverseProxy(ordersURL)
	paymentsProxy := newReverseProxy(paymentsURL)

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	})

	mux.HandleFunc("/orders", func(w http.ResponseWriter, r *http.Request) {
		ordersProxy.ServeHTTP(w, r)
	})

	mux.HandleFunc("/orders/", func(w http.ResponseWriter, r *http.Request) {
		ordersProxy.ServeHTTP(w, r)
	})

	mux.HandleFunc("/accounts", func(w http.ResponseWriter, r *http.Request) {
		paymentsProxy.ServeHTTP(w, r)
	})

	mux.HandleFunc("/accounts/", func(w http.ResponseWriter, r *http.Request) {
		paymentsProxy.ServeHTTP(w, r)
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("Gateway starting on port %s", port)
	log.Printf("Orders Service: %s", ordersURL)
	log.Printf("Payments Service: %s", paymentsURL)

	if err := server.ListenAndServe(); err != nil &&
		err != http.ErrServerClosed {
		log.Fatalf("gateway stopped: %v", err)
	}
}

func newReverseProxy(target string) *httputil.ReverseProxy {
	targetURL, err := url.Parse(target)
	if err != nil {
		log.Fatalf("invalid service URL %q: %v", target, err)
	}

	if targetURL.Scheme == "" || targetURL.Host == "" {
		log.Fatalf("service URL must contain scheme and host: %q", target)
	}

	proxy := httputil.NewSingleHostReverseProxy(targetURL)

	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf(
			"proxy error: method=%s path=%s target=%s error=%v",
			r.Method,
			r.URL.Path,
			target,
			err,
		)

		http.Error(
			w,
			"service temporarily unavailable",
			http.StatusBadGateway,
		)
	}

	proxy.Director = func(req *http.Request) {
		req.URL.Scheme = targetURL.Scheme
		req.URL.Host = targetURL.Host
		req.Host = targetURL.Host

		if targetURL.Path != "" {
			req.URL.Path = strings.TrimRight(targetURL.Path, "/") +
				"/" + strings.TrimLeft(req.URL.Path, "/")
		}

		if targetURL.RawQuery != "" {
			if req.URL.RawQuery == "" {
				req.URL.RawQuery = targetURL.RawQuery
			} else {
				req.URL.RawQuery += "&" + targetURL.RawQuery
			}
		}

		req.Header.Set("X-Forwarded-Host", req.Host)
	}

	return proxy
}
