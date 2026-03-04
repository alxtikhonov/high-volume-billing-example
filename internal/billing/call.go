package billing

import (
    "context"
    "encoding/json"
    "fmt"
    "time"

    "github.com/go-redis/redis/v8"
    "github.com/google/uuid"
)

var (
    ErrInsufficientFunds = fmt.Errorf("insufficient funds")
    ErrSessionNotFound   = fmt.Errorf("session not found")
)

type StartCallRequest struct {
    CallerID string  `json:"caller_id"`
    CalleeID string  `json:"callee_id"`
    Rate     float64 `json:"rate"` // pesos per minute
}

type CallSession struct {
    SessionID string    `json:"session_id"`
    CallerID  string    `json:"caller_id"`
    CalleeID  string    `json:"callee_id"`
    Rate      float64   `json:"rate"`
    StartedAt time.Time `json:"started_at"`
    MaxCost   float64   `json:"max_cost"`
}

type EndCallRequest struct {
    SessionID string `json:"session_id"`
}

type CDR struct {
    SessionID    string    `json:"session_id"`
    CallerID     string    `json:"caller_id"`
    CalleeID     string    `json:"callee_id"`
    StartTime    time.Time `json:"start_time"`
    EndTime      time.Time `json:"end_time"`
    DurationSec  int       `json:"duration_sec"`
    Cost         float64   `json:"cost"`
    RateApplied  float64   `json:"rate_applied"`
}

func StartCall(ctx context.Context, rdb *redis.Client, req StartCallRequest) (*CallSession, error) {
    sessionID := uuid.New().String()
    startTime := time.Now()
    
    // Reserve enough for 10 minutes as safety buffer
    maxCost := req.Rate * 10.0

    script := redis.NewScript(startCallLua)
    res, err := script.Run(ctx, rdb, 
	[]string{"balance:" + req.CallerID},
	maxCost, sessionID, req.Rate, req.CalleeID, startTime.Unix(),
    ).Result()

    if err != nil {
	return nil, fmt.Errorf("redis error: %w", err)
    }

    if res.(int64) == 0 {
	return nil, ErrInsufficientFunds
    }

    return &CallSession{
	SessionID: sessionID,
	CallerID:  req.CallerID,
	CalleeID:  req.CalleeID,
	Rate:      req.Rate,
	StartedAt: startTime,
	MaxCost:   maxCost,
    }, nil
}

func EndCall(ctx context.Context, rdb *redis.Client, req EndCallRequest) (*CDR, error) {
    sessionKey := "session:" + req.SessionID
    data, err := rdb.Get(ctx, sessionKey).Bytes()
    if err == redis.Nil {
	return nil, ErrSessionNotFound
    }
    if err != nil {
	return nil, fmt.Errorf("failed to get session: %w", err)
    }

    var session CallSession
    if err := json.Unmarshal(data, &session); err != nil {
	return nil, fmt.Errorf("failed to parse session: %w", err)
    }

    endTime := time.Now()
    durationSec := int(endTime.Sub(session.StartedAt).Seconds())
    actualCost := session.Rate * (float64(durationSec) / 60.0)

    script := redis.NewScript(endCallLua)
    res, err := script.Run(ctx, rdb,
	[]string{sessionKey, "balance:" + session.CallerID},
	actualCost, endTime.Unix(), durationSec,
    ).Result()

    if err != nil || res.(int64) == 0 {
	return nil, fmt.Errorf("failed to process refund: %w", err)
    }

    cdr := &CDR{
	SessionID:   session.SessionID,
	CallerID:    session.CallerID,
	CalleeID:    session.CalleeID,
	StartTime:   session.StartedAt,
	EndTime:     endTime,
	DurationSec: durationSec,
	Cost:        actualCost,
	RateApplied: session.Rate,
    }

    return cdr, nil
}