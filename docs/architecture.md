# Architecture

This document describes the repository as implemented in Go, Redis, and PostgreSQL. For the README-level overview, see the [main README](../README.md). The diagram below matches the actual code paths; there is no HTTP server in the worker and the API never writes to PostgreSQL.

![High-Volume Billing Example architecture](../assets/architecture.svg)

## Components

| Component | Entry point | Responsibilities |
|---|---|---|
| Go API | `cmd/api/main.go` | JSON HTTP server on `API_PORT` (default `8080`) using `gorilla/mux`. Routes: `POST /call/start`, `POST /call/end`, `GET /health`. Connects to Redis at startup with pool size `REDIS_POOL_SIZE` (default 500). Graceful shutdown on `SIGINT`/`SIGTERM` with a 30 s timeout. |
| Go worker | `cmd/worker/main.go`, `internal/worker/processor.go` | Connects to Redis and PostgreSQL, creates the `cdr_stream` consumer group `billing_workers` if missing, and loops on `XREADGROUP` + PostgreSQL batch transaction + `XACK`. Consumer name comes from `CONSUMER_NAME` (default `worker-1`). |
| Load simulator | `cmd/simulator/main.go` | Spawns one goroutine per virtual user (`-users`, default 1000), each making `-calls` calls (default 50) and choosing a short call with probability `-short-ratio` (default 0.7). Seeds `balance:user-N = 100` for its virtual users. Writes to Redis directly with inline Lua scripts and never calls the HTTP API. |
| Billing package | `internal/billing/call.go`, `scripts.go` | Request validation, `StartCall`, `EndCall`, CDR decoding, and the two Redis Lua scripts. Errors: `ErrInsufficientFunds`, `ErrSessionNotFound`, `ErrInvalidRequest`. |
| Redis client | `internal/redis/client.go` | `redis.NewClient` plus a 5 s startup `PING`; failure panics. Package name is `client` although the import path ends in `/internal/redis`. |
| PostgreSQL client | `internal/postgres/client.go` | `sql.Open("postgres", dsn)` with max 50 open / 10 idle connections and 5 min connection lifetime; pings at startup. |
| Schema | `internal/postgres/schema.sql` | Idempotent DDL for the partitioned `cdr` table, indexes, example 2024 partitions, `cdr_default` partition, and the unused `balance_history` / `invoices` tables and `create_cdr_partition()` function. |

## Request flows

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Go API (cmd/api)
    participant R as Redis
    participant W as Go Worker (cmd/worker)
    participant P as PostgreSQL

    C->>A: POST /call/start {caller_id, callee_id, rate}
    A->>A: validate non-empty IDs and rate > 0
    A->>R: EVALSHA startCallLua, KEYS=[balance:<caller>]
    R-->>A: 1 reserved, or 0 insufficient
    A-->>C: 200 CallSession JSON, or 402

    C->>A: POST /call/end {session_id}
    A->>R: GET session:<session_id>
    R-->>A: session JSON (started_at as Unix seconds)
    A->>R: EVALSHA endCallLua, KEYS=[session:<id>, balance:<caller>]
    R-->>A: refund + DEL + XADD cdr_stream (payload=CDR JSON)
    A-->>C: 200 CDR JSON

    loop long poll, up to 5 s
        W->>R: XREADGROUP GROUP billing_workers CONSUMER > COUNT 100 BLOCK 5000
        R-->>W: up to 100 messages
        W->>P: BEGIN, prepared INSERT ... ON CONFLICT (session_id, start_time) DO NOTHING, COMMIT
        W->>R: XACK message IDs after commit
    end
```

### Start call (`POST /call/start`)

Request body: `{"caller_id": "...", "callee_id": "...", "rate": 2.5}` where `rate` is per minute.

1. `billing.StartCall` rejects empty `caller_id`/`callee_id`, non-positive rates, and NaN/Inf rates with `ErrInvalidRequest`; the API returns `400`.
2. It creates a UUID session ID, sets `startTime := time.Now().UTC()`, and computes `maxCost = rate * 10.0` (a ten-minute safety buffer; stored/echoed as a float).
3. It runs `startCallLua` with key `balance:<caller_id>` and arguments `maxCost`, session ID, rate, callee ID, and `startTime.Unix()`.
4. The Lua script:
   - reads `balance:<caller_id>`; if missing or `balance < maxCost`, returns `0` (`402 insufficient funds`);
   - otherwise debits with `INCRBYFLOAT balance -maxCost` (fractional rates require this rather than integer-only `DECRBY`);
   - stores `session:<session_id>` as JSON with `session_id`, `caller_id`, `callee_id`, `rate`, `started_at` (Unix seconds), `max_cost`, and a 24-hour TTL (`EXPIRE 86400`);
   - returns `1`.
5. On success the API returns `200` with the generated `CallSession` (UTC RFC 3339 `started_at`, `max_cost`).

The `balance:` key must already exist when the call starts; there is no account-creation endpoint.

### End call (`POST /call/end`)

Request body: `{"session_id": "..."}`.

1. `billing.EndCall` rejects an empty session ID with `ErrInvalidRequest` (`400`).
2. It reads `session:<session_id>`. A missing key returns `ErrSessionNotFound` (`404`).
3. It decodes the stored JSON using `storedSession`, where `started_at` is an `int64` Unix timestamp. It computes `startTime = time.Unix(started_at, 0).UTC()`, `endTime = time.Now().UTC()`, `durationSec = int(endTime.Sub(startTime).Seconds())`, and `actualCost = rate * durationSec / 60`.
4. It runs `endCallLua` with keys `session:<id>` and `balance:<caller_id>` and arguments `actualCost`, `endTime.Unix()`, `durationSec`:
   - if the session disappeared between the GET and the script, returns `0` (`404`);
   - computes `toRefund = max_cost - actualCost`; if positive, calls `INCRBYFLOAT balance toRefund`; if the call exceeded the reservation (`toRefund <= 0`), **no extra debit is applied**;
   - deletes `session:<id>`;
   - builds a CDR with `start_time` and `end_time` as **Unix seconds**, `duration_sec`, `cost`, and `rate_applied`, and appends it with `XADD cdr_stream * payload <json>`;
   - returns `1`.
5. The API returns `200` with a `CDR` JSON object whose timestamps are RFC 3339 (Go `time.Time` marshaling), not Unix seconds. The HTTP shape and stream shape therefore differ.

Duration is whole seconds; calls shorter than one second cost `0`.

### Worker persistence

1. On startup the worker connects to Redis and PostgreSQL, then calls `XGroupCreateMkStream(ctx, "cdr_stream", "billing_workers", "0")`; a `BUSYGROUP` error is ignored, other errors are fatal.
2. `CDRProcessor.Start` loops over `processBatch` until its context is cancelled; a batch error is logged, followed by a 1 s sleep.
3. `processBatch` blocks in `XREADGROUP` for up to 5 s (`PollTimeout`) and reads at most 100 messages from `cdr_stream` using `>` (new messages only) for consumer `CONSUMER_NAME`.
4. For each message:
   - a missing/non-string `payload` field is logged and acknowledged immediately with `XACK`;
   - JSON decoding uses `billing.CDR.UnmarshalJSON`, which accepts either Unix-second numbers (Lua stream format) or RFC 3339 strings for `start_time`/`end_time`; malformed payloads are logged, acknowledged, and skipped;
   - valid CDRs are inserted with `INSERT INTO cdr (...) VALUES (...) ON CONFLICT (session_id, start_time) DO NOTHING` inside the batch transaction.
5. After the transaction commits, the worker sends one `XACK` for all successfully inserted message IDs. If the commit fails, no valid-message IDs are acknowledged and the transaction is rolled back. Pending messages are not later reclaimed by this code (see failure semantics).
6. It logs `Processed N CDRs` where N is the number of inserted/acknowledged valid messages in the batch.

## Redis data model

| Key | Type | Written by | Details |
|---|---|---|---|
| `balance:<caller_id>` | String (decimal) | Seeded externally or by the simulator; updated by both Lua scripts | Check and debit/credit happen only inside Lua. API reservation debits `rate × 10`; end call refunds the unused amount if positive. |
| `session:<session_id>` | String (JSON) | `startCallLua`; deleted by `endCallLua` | Fields: `session_id`, `caller_id`, `callee_id`, `rate`, `started_at` (Unix seconds), `max_cost`. TTL 86400 s. Simulator's inline script writes the same shape. |
| `cdr_stream` | Redis Stream | `endCallLua` (API) and simulator's `completeCall` Lua | One entry per ended call with a single field `payload` containing CDR JSON. Message ID is `*`. Consumer group `billing_workers` is created by the worker at startup. |

Notes:

- The Lua scripts reference `session:` and `cdr_stream` by name inside the script instead of receiving them in `KEYS`; this works on a single Redis instance but is not safe on Redis Cluster.
- Compose runs Redis with `--appendonly yes` and a named volume. There is no replication or sentinel configuration.
- A Redis Lua runtime error does not roll back writes already performed by that script; scripts are expected to be tested before deployment.

## PostgreSQL data model

`internal/postgres/schema.sql` defines:

| Object | Purpose / status |
|---|---|
| `cdr` | Partitioned table (`PARTITION BY RANGE (start_time)`) with columns `session_id UUID`, `caller_id VARCHAR(20)`, `callee_id VARCHAR(20)`, `start_time TIMESTAMPTZ`, `end_time TIMESTAMPTZ`, `duration_seconds INTEGER`, `cost DECIMAL(10,4)`, `rate_applied DECIMAL(10,4)`, `created_at TIMESTAMPTZ DEFAULT NOW()`. Primary key is `(session_id, start_time)` because a partitioned table's primary key must include the partition key. |
| `cdr_2024_01` … `cdr_2024_06` | Example monthly partitions for January–June 2024. |
| `cdr_default` | Default partition so inserts for dates outside the example months succeed (verified with 2026 dates). |
| `idx_cdr_caller_time`, `idx_cdr_start_time` | Indexes on `cdr(caller_id, start_time)` and `cdr(start_time)`. |
| `balance_history` | Schema only; not read or written by the Go code. |
| `invoices` | Schema only; not read or written by the Go code. |
| `create_cdr_partition()` | PL/pgSQL helper that would create next month's partition; defined but not called by the application or scheduled. |

The DDL uses `IF NOT EXISTS` and `CREATE OR REPLACE FUNCTION`, so `psql -v ON_ERROR_STOP=1` can re-apply it. Docker Compose mounts `schema.sql` into `/docker-entrypoint-initdb.d/`, which PostgreSQL executes only when initializing a fresh data directory; an existing volume needs `make migrate` or a volume reset.

## Failure and edge-case behavior

| Situation | Behavior in this code |
|---|---|
| Missing balance key or insufficient funds | Lua returns `0`; API responds `402 insufficient funds`; no money moves. |
| Invalid start request (empty IDs, rate ≤ 0) | `ErrInvalidRequest`; API responds `400`. |
| Unknown or already-ended session | `404 session not found`; end call is not idempotent. |
| Redis unavailable at API/worker/simulator startup | `NewRedisClient` panics with `Failed to connect to Redis: ...`. |
| PostgreSQL unavailable at worker startup | Worker logs fatal and exits. |
| DB error during a batch | Transaction rolls back; no valid-message IDs are acked; error is logged and the worker sleeps 1 s. Because the worker only reads with `>`, those pending messages are not retried automatically. |
| Malformed stream message | Logged, acked, and dropped; the rest of the batch continues. |
| Call never ended | Reservation stays debited; session key expires after 24 h; no refund/reconciliation job exists. |
| Call longer than 10 minutes via API | Actual cost exceeds the reservation; no extra debit occurs. |
| Call ended, response lost | CDR has been appended to the stream and may be persisted; retrying `/call/end` returns `404`. |
| Worker redelivery/duplicate message | `ON CONFLICT (session_id, start_time) DO NOTHING` avoids a duplicate row for the same key. |
| Multiple workers | Each must set a unique `CONSUMER_NAME`; stream and group names are hardcoded. |
| Overlong or non-UUID identifiers | PostgreSQL insert fails (`VARCHAR(20)`, `UUID`); the batch rolls back and messages remain pending. |

## Source map

| File | Role |
|---|---|
| `cmd/api/main.go` | Router, handlers, status mapping, Redis client setup, graceful shutdown |
| `cmd/worker/main.go` | Redis/PostgreSQL setup, group creation, consumer loop |
| `cmd/simulator/main.go` | Virtual-user goroutines, inline Lua scripts, direct Redis traffic |
| `internal/billing/call.go` | Request validation, `StartCall`/`EndCall`, session/CDR types, flexible CDR time decoding |
| `internal/billing/scripts.go` | `startCallLua` and `endCallLua` |
| `internal/billing/models.go` | Placeholder comment; types live in `call.go` |
| `internal/worker/processor.go` | Consumer group processing, batch transaction, conflict handling, post-commit `XACK` |
| `internal/redis/client.go` | Redis connection and startup ping |
| `internal/postgres/client.go` | PostgreSQL pool setup and ping |
| `internal/postgres/schema.sql` | Idempotent schema, partitions, unused tables, helper function |
| `docker-compose.yml` | Redis 7 and PostgreSQL 15 services, volumes, schema mount |
| `Makefile` | `build`, `run-api`, `run-worker`, `run-simulator`, `migrate`, `clean`, `deps`, `test` targets |

## Relationship to `cdr_billing`

This architecture is an online transactional service: live balance reservations, session state, a stream, and a relational cold store. [`cdr_billing`](https://github.com/alxtikhonov/cdr_billing) is a Python batch pipeline for rating, routing, deduplicating, aggregating, and reconciling vendor CDR files. They are complementary layers, not alternative implementations of the same component; see the comparison table in the [README](../README.md#how-this-relates-to-cdr_billing). No code is shared and no integration exists.
