package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/high-volume-billing/internal/billing"
)

type Config struct {
	Stream      string
	Group       string
	Consumer    string
	BatchSize   int
	PollTimeout time.Duration
}

type CDRProcessor struct {
	rdb    *redis.Client
	db     *sql.DB
	config *Config
}

func NewCDRProcessor(rdb *redis.Client, db *sql.DB, config *Config) *CDRProcessor {
	return &CDRProcessor{
		rdb:    rdb,
		db:     db,
		config: config,
	}
}

func (p *CDRProcessor) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			if err := p.processBatch(ctx); err != nil {
				log.Printf("Error processing batch: %v", err)
				time.Sleep(1 * time.Second)
			}
		}
	}
}

func (p *CDRProcessor) processBatch(ctx context.Context) error {
	streams, err := p.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    p.config.Group,
		Consumer: p.config.Consumer,
		Streams:  []string{p.config.Stream, ">"},
		Count:    int64(p.config.BatchSize),
		Block:    p.config.PollTimeout,
	}).Result()

	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read from stream: %w", err)
	}

	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return nil
	}

	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, `
	INSERT INTO cdr (
	    session_id, caller_id, callee_id, 
	    start_time, end_time, duration_seconds, 
	    cost, rate_applied
	) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	ON CONFLICT (session_id, start_time) DO NOTHING
    `)
	if err != nil {
		return fmt.Errorf("failed to prepare statement: %w", err)
	}
	defer stmt.Close()

	ackIDs := make([]string, 0, len(streams[0].Messages))

	for _, msg := range streams[0].Messages {
		payload, ok := msg.Values["payload"].(string)
		if !ok {
			log.Printf("Invalid message format: %v", msg.Values)
			p.ack(ctx, msg.ID)
			continue
		}

		var cdr billing.CDR
		if err := json.Unmarshal([]byte(payload), &cdr); err != nil {
			log.Printf("Failed to unmarshal CDR: %v", err)
			p.ack(ctx, msg.ID)
			continue
		}

		_, err = stmt.ExecContext(ctx,
			cdr.SessionID, cdr.CallerID, cdr.CalleeID,
			cdr.StartTime, cdr.EndTime, cdr.DurationSec,
			cdr.Cost, cdr.RateApplied,
		)
		if err != nil {
			return fmt.Errorf("failed to insert CDR: %w", err)
		}

		// Messages are acknowledged only after the batch transaction commits.
		// Malformed messages above are acknowledged immediately because no
		// database state depends on them.
		ackIDs = append(ackIDs, msg.ID)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	if len(ackIDs) > 0 {
		if err := p.rdb.XAck(ctx, p.config.Stream, p.config.Group, ackIDs...).Err(); err != nil {
			return fmt.Errorf("failed to ack messages: %w", err)
		}
	}

	log.Printf("Processed %d CDRs", len(ackIDs))
	return nil
}

func (p *CDRProcessor) ack(ctx context.Context, msgID string) error {
	return p.rdb.XAck(ctx, p.config.Stream, p.config.Group, msgID).Err()
}
