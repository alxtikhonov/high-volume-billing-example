package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/gorilla/mux"
	"github.com/high-volume-billing/internal/billing"
	"github.com/high-volume-billing/internal/redis"
)

func main() {
	// Connect to Redis
	rdb := client.NewRedisClient(&redis.Options{
		Addr:         getEnv("REDIS_ADDR", "localhost:6379"),
		Password:     getEnv("REDIS_PASSWORD", ""),
		PoolSize:     getEnvAsInt("REDIS_POOL_SIZE", 500),
		MinIdleConns: 50,
	})

	// Setup router
	r := mux.NewRouter()
	r.HandleFunc("/call/start", startCallHandler(rdb)).Methods("POST")
	r.HandleFunc("/call/end", endCallHandler(rdb)).Methods("POST")
	r.HandleFunc("/health", healthCheck).Methods("GET")

	srv := &http.Server{
		Addr:         ":" + getEnv("API_PORT", "8080"),
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Graceful shutdown
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	log.Printf("API server started on port %s", getEnv("API_PORT", "8080"))

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}
}

func startCallHandler(rdb *redis.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req billing.StartCallRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", 400)
			return
		}

		session, err := billing.StartCall(r.Context(), rdb, req)
		if err != nil {
			status := http.StatusInternalServerError
			switch {
			case errors.Is(err, billing.ErrInsufficientFunds):
				status = http.StatusPaymentRequired
			case errors.Is(err, billing.ErrInvalidRequest):
				status = http.StatusBadRequest
			}
			http.Error(w, err.Error(), status)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(session)
	}
}

func endCallHandler(rdb *redis.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req billing.EndCallRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", 400)
			return
		}

		cdr, err := billing.EndCall(r.Context(), rdb, req)
		if err != nil {
			status := http.StatusInternalServerError
			switch {
			case errors.Is(err, billing.ErrSessionNotFound):
				status = http.StatusNotFound
			case errors.Is(err, billing.ErrInvalidRequest):
				status = http.StatusBadRequest
			}
			http.Error(w, err.Error(), status)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(cdr)
	}
}

func healthCheck(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func getEnvAsInt(key string, fallback int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return fallback
}
