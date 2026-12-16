package billing

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
)

var (
	ErrInsufficientFunds = fmt.Errorf("insufficient funds")
	ErrSessionNotFound   = fmt.Errorf("session not found")
	ErrInvalidRequest    = fmt.Errorf("invalid request: caller_id, callee_id and a positive finite rate are required")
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
	SessionID   string    `json:"session_id"`
	CallerID    string    `json:"caller_id"`
	CalleeID    string    `json:"callee_id"`
	StartTime   time.Time `json:"start_time"`
	EndTime     time.Time `json:"end_time"`
	DurationSec int       `json:"duration_sec"`
	Cost        float64   `json:"cost"`
	RateApplied float64   `json:"rate_applied"`
}

// storedSession mirrors the JSON that the start-call Lua script stores in
// session:<id>. started_at is a Unix timestamp in seconds, not an RFC 3339
// string, so it cannot be decoded directly into CallSession.StartedAt.
type storedSession struct {
	SessionID string  `json:"session_id"`
	CallerID  string  `json:"caller_id"`
	CalleeID  string  `json:"callee_id"`
	Rate      float64 `json:"rate"`
	StartedAt int64   `json:"started_at"`
	MaxCost   float64 `json:"max_cost"`
}

// UnmarshalJSON accepts both wire formats used by this example: the HTTP API
// returns RFC 3339 timestamps, while the Lua scripts publish Unix timestamps
// (seconds) to the Redis Stream consumed by the worker.
func (c *CDR) UnmarshalJSON(data []byte) error {
	type alias CDR
	aux := &struct {
		StartTime json.RawMessage `json:"start_time"`
		EndTime   json.RawMessage `json:"end_time"`
		*alias
	}{alias: (*alias)(c)}

	if err := json.Unmarshal(data, aux); err != nil {
		return err
	}

	var err error
	if c.StartTime, err = parseFlexibleTime(aux.StartTime); err != nil {
		return fmt.Errorf("invalid start_time: %w", err)
	}
	if c.EndTime, err = parseFlexibleTime(aux.EndTime); err != nil {
		return fmt.Errorf("invalid end_time: %w", err)
	}
	return nil
}

func parseFlexibleTime(raw json.RawMessage) (time.Time, error) {
	if len(raw) == 0 {
		return time.Time{}, nil
	}
	var unixSeconds float64
	if err := json.Unmarshal(raw, &unixSeconds); err == nil {
		return time.Unix(int64(unixSeconds), 0).UTC(), nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return time.Time{}, err
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, err
	}
	return parsed, nil
}

func StartCall(ctx context.Context, rdb *redis.Client, req StartCallRequest) (*CallSession, error) {
	if req.CallerID == "" || req.CalleeID == "" || req.Rate <= 0 || math.IsNaN(req.Rate) || math.IsInf(req.Rate, 0) {
		return nil, ErrInvalidRequest
	}

	sessionID := uuid.New().String()
	startTime := time.Now().UTC()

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
	if req.SessionID == "" {
		return nil, ErrInvalidRequest
	}

	sessionKey := "session:" + req.SessionID
	data, err := rdb.Get(ctx, sessionKey).Bytes()
	if err == redis.Nil {
		return nil, ErrSessionNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get session: %w", err)
	}

	var session storedSession
	if err := json.Unmarshal(data, &session); err != nil {
		return nil, fmt.Errorf("failed to parse session: %w", err)
	}

	endTime := time.Now().UTC()
	startTime := time.Unix(session.StartedAt, 0).UTC()
	durationSec := int(endTime.Sub(startTime).Seconds())
	actualCost := session.Rate * (float64(durationSec) / 60.0)

	script := redis.NewScript(endCallLua)
	res, err := script.Run(ctx, rdb,
		[]string{sessionKey, "balance:" + session.CallerID},
		actualCost, endTime.Unix(), durationSec,
	).Result()

	if err != nil {
		return nil, fmt.Errorf("failed to process refund: %w", err)
	}
	if res.(int64) == 0 {
		return nil, ErrSessionNotFound
	}

	cdr := &CDR{
		SessionID:   session.SessionID,
		CallerID:    session.CallerID,
		CalleeID:    session.CalleeID,
		StartTime:   startTime,
		EndTime:     endTime,
		DurationSec: durationSec,
		Cost:        actualCost,
		RateApplied: session.Rate,
	}

	return cdr, nil
}
