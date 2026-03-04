package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/go-redis/redis/v8"
    "github.com/high-volume-billing/internal/postgres"
    "github.com/high-volume-billing/internal/redis/client"
    "github.com/high-volume-billing/internal/worker"
)

func main() {
    // Connect to Redis
    rdb := client.NewRedisClient(&redis.Options{
	Addr:         getEnv("REDIS_ADDR", "localhost:6379"),
	Password:     getEnv("REDIS_PASSWORD", ""),
	PoolSize:     100,
	MinIdleConns: 10,
    })

    // Connect to PostgreSQL
    db, err := postgres.NewClient(getEnv("POSTGRES_URL", "postgres://user:pass@localhost:5432/billing?sslmode=disable"))
    if err != nil {
	log.Fatalf("Failed to connect to postgres: %v", err)
    }
    defer db.Close()

    // Create consumer group if not exists
    ctx := context.Background()
    rdb.XGroupCreateMkStream(ctx, "cdr_stream", "billing_workers", "0").Err()

    // Start worker
    processor := worker.NewCDRProcessor(rdb, db, &worker.Config{
	Stream:      "cdr_stream",
	Group:       "billing_workers",
	Consumer:    "worker-1",
	BatchSize:   100,
	PollTimeout: 5 * time.Second,
    })

    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    go func() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	cancel()
    }()

    log.Println("Worker started, waiting for CDRs...")
    if err := processor.Start(ctx); err != nil {
	log.Fatalf("Worker failed: %v", err)
    }
}

func getEnv(key, fallback string) string {
    if val := os.Getenv(key); val != "" {
	return val
    }
    return fallback
}