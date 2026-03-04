package client

import (
    "context"
    "time"

    "github.com/go-redis/redis/v8"
)

func NewRedisClient(opts *redis.Options) *redis.Client {
    client := redis.NewClient(opts)

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    if err := client.Ping(ctx).Err(); err != nil {
	panic("Failed to connect to Redis: " + err.Error())
    }

    return client
}