package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"github.com/high-volume-billing/internal/redis"
)

var (
	users      = flag.Int("users", 1000, "number of virtual users")
	calls      = flag.Int("calls", 50, "calls per user")
	shortRatio = flag.Float64("short-ratio", 0.7, "ratio of short calls (1-60s)")
)

func main() {
	flag.Parse()

	rdb := client.NewRedisClient(&redis.Options{
		Addr:         getEnv("REDIS_ADDR", "localhost:6379"),
		Password:     getEnv("REDIS_PASSWORD", ""),
		PoolSize:     500,
		MinIdleConns: 50,
	})
	defer rdb.Close()

	// Initialize balances
	ctx := context.Background()
	for i := 0; i < *users; i++ {
		callerID := fmt.Sprintf("user-%d", 1000+i)
		rdb.Set(ctx, "balance:"+callerID, 100.0, 0)
	}

	log.Printf("Starting simulation with %d users, %d calls each", *users, *calls)

	var wg sync.WaitGroup
	startTime := time.Now()

	for i := 0; i < *users; i++ {
		wg.Add(1)
		callerID := fmt.Sprintf("user-%d", 1000+i)
		go simulateUser(&wg, rdb, callerID, *calls, *shortRatio)
		time.Sleep(10 * time.Millisecond) // Gradual start
	}

	wg.Wait()
	duration := time.Since(startTime)
	log.Printf("Simulation completed in %v", duration)
}

func simulateUser(wg *sync.WaitGroup, rdb *redis.Client, callerID string, callCount int, shortRatio float64) {
	defer wg.Done()

	for i := 0; i < callCount; i++ {
		sessionID := uuid.New().String()
		calleeID := fmt.Sprintf("user-%d", 2000+rand.Intn(100))
		ratePerMinute := 0.5 + rand.Float64()*1.5

		// Random call duration based on ratio
		var callDuration time.Duration
		if rand.Float64() < shortRatio {
			callDuration = time.Duration(10+rand.Intn(50)) * time.Second
		} else {
			callDuration = time.Duration(120+rand.Intn(300)) * time.Second
		}

		maxCost := ratePerMinute * (callDuration.Minutes() + 1.0)

		// Start call - atomic reservation
		if !reserveFunds(rdb, callerID, sessionID, maxCost, ratePerMinute, calleeID) {
			continue // Insufficient funds
		}

		// Simulate call
		time.Sleep(callDuration)

		// End call - calculate cost and refund
		completeCall(rdb, sessionID, callerID, ratePerMinute, callDuration)
	}
}

func reserveFunds(rdb *redis.Client, callerID, sessionID string, maxCost, rate float64, calleeID string) bool {
	ctx := context.Background()

	script := redis.NewScript(`
	local balance = redis.call('GET', KEYS[1])
	if not balance or tonumber(balance) < tonumber(ARGV[1]) then
	    return 0
	end
	redis.call('INCRBYFLOAT', KEYS[1], -tonumber(ARGV[1]))
	
	local session = {
	    session_id = ARGV[2],
	    caller_id = string.match(KEYS[1], "balance:(.+)"),
	    callee_id = ARGV[5],
	    rate = tonumber(ARGV[3]),
	    started_at = tonumber(ARGV[4]),
	    max_cost = tonumber(ARGV[1])
	}
	redis.call('SET', 'session:' .. ARGV[2], cjson.encode(session))
	redis.call('EXPIRE', 'session:' .. ARGV[2], 86400)
	return 1
    `)

	res, err := script.Run(ctx, rdb,
		[]string{"balance:" + callerID},
		maxCost, sessionID, rate, time.Now().Unix(), calleeID,
	).Result()

	if err != nil {
		log.Printf("Reservation failed: %v", err)
		return false
	}

	return res.(int64) == 1
}

func completeCall(rdb *redis.Client, sessionID, callerID string, rate float64, duration time.Duration) {
	ctx := context.Background()

	actualCost := rate * duration.Minutes()

	script := redis.NewScript(`
	local session_json = redis.call('GET', KEYS[1])
	if not session_json then
	    return 0
	end
	
	local session = cjson.decode(session_json)
	local to_refund = session.max_cost - tonumber(ARGV[1])
	
	if to_refund > 0 then
	    redis.call('INCRBYFLOAT', KEYS[2], to_refund)
	end
	
	redis.call('DEL', KEYS[1])
	
	-- Publish to stream
	local cdr = {
	    session_id = session.session_id,
	    caller_id = session.caller_id,
	    callee_id = session.callee_id,
	    start_time = session.started_at,
	    end_time = tonumber(ARGV[2]),
	    duration_sec = tonumber(ARGV[3]),
	    cost = tonumber(ARGV[1]),
	    rate_applied = session.rate
	}
	redis.call('XADD', 'cdr_stream', '*', 'payload', cjson.encode(cdr))
	
	return 1
    `)

	script.Run(ctx, rdb,
		[]string{"session:" + sessionID, "balance:" + callerID},
		actualCost, time.Now().Unix(), int(duration.Seconds()),
	)
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
