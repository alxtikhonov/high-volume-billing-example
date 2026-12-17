![High-Volume Billing Example cover](assets/cover.png)

# High-Volume Billing Example

A compact, runnable Go example of a **transactional billing hot path**: an HTTP API that atomically reserves and settles caller balances in Redis, a Redis Streams-backed worker that persists CDRs into a partitioned PostgreSQL table, and a load simulator that drives concurrent simulated calls.

The original project description frames this as example code for handling **10,000+ transactions per second** in a billing system. That figure is a design target, not a benchmark result published in this repository — see [Performance Benchmarks](#performance-benchmarks).

> **Status:** portfolio/reference example, not production software. It has been verified locally end to end (see [Testing](#testing) and [docs/examples.md](docs/examples.md)). No hosted live demo is currently deployed.

## How this relates to `cdr_billing`

[`alxtikhonov/cdr_billing`](https://github.com/alxtikhonov/cdr_billing) is a separate, complementary repository. **They demonstrate different architectural approaches and are not duplicates or replacements for each other.**

| | High-Volume Billing Example (this repository) | [`cdr_billing`](https://github.com/alxtikhonov/cdr_billing) |
|---|---|---|
| Core question | How do we authorize and record billing transactions under concurrency? | How do we rate, aggregate, and reconcile CDR files exported by VoIP switches? |
| Architectural style | Online transactional service: HTTP API + asynchronous worker + load simulator | Offline batch pipeline: Python CLI processing flat files |
| Language / runtime | Go 1.21 module, compiled binaries | Python 3.9+ |
| Hot-path mechanics | Redis Lua atomic balance reserve/refund, Redis Streams, PostgreSQL batch inserts and range partitions | Parse → quarantine → dedup → rate (longest-prefix match) → route/LCR → aggregate → reconcile; Parquet/CSV with optional DuckDB |
| Inputs | Live `call/start` and `call/end` events over HTTP; the simulator writes directly to Redis | Medio (pipe-delimited) and Sonus (CSV) CDR exports, illustrated field layouts |
| Storage | Redis 7 + PostgreSQL 15 | Parquet/CSV files; optional DuckDB for SQL-side aggregation, dedup verification and reconciliation |
| What it does *not* contain | Rating decks, least-cost routing, CDR parsing, aggregation, reconciliation, vendor switch formats | HTTP API, Redis, PostgreSQL, online balance reservations, concurrency control for live sessions, or a load simulator |
| Overlap | Shared domain vocabulary: "billing" and CDR (call detail record). Both care about correct monetary records. | Same |
| Relationship | Different layers of a billing stack. A CDR emitted by this example could in principle become an input to a rating/reconciliation pipeline, but no integration exists. Both repositories remain independent. | |

`cdr_billing` is MIT-licensed. This repository currently has **no `LICENSE` file** (see [License](#license)); neither project's license or scope should be assumed to apply to the other.

## Problem Statement

A real-time billing hot path has to answer a few hard questions on every call:

- **Can this caller afford the call?** The check and the reservation must be atomic, or two concurrent calls can both spend the same balance.
- **How do we keep the API fast?** Balance checks and session updates need sub-millisecond storage operations; durable CDR inserts should not sit on the request's critical path.
- **How do we record what happened?** Every finished call must become a durable, auditable CDR that can later be queried, rated, invoiced, or reconciled.
- **How does the data set keep growing?** Billing records accumulate forever, so the cold store has to be partitioned and the write path has to batch work.

This repository is a deliberately small example of one way to answer those questions: Redis owns the concurrency-sensitive hot state, an append-only Redis Stream transports CDRs, and PostgreSQL owns durable storage. It is a teaching/portfolio artifact, not a claim that this exact design is sufficient for a real carrier.

## Solution

1. **Go API (`cmd/api`)** exposes `POST /call/start`, `POST /call/end`, and `GET /health`.
   - Starting a call runs an atomic Redis Lua script that checks the caller's balance, reserves a maximum cost (rate × 10 minutes), and stores a session with a 24-hour TTL.
   - Ending a call computes the actual cost, runs a second Lua script that refunds the unused reservation, deletes the session, and appends a CDR to the `cdr_stream` Redis Stream.
2. **Go worker (`cmd/worker`)** reads `cdr_stream` through the `billing_workers` consumer group in batches of up to 100, decodes each CDR, inserts the batch in one PostgreSQL transaction, and acknowledges the messages only after the commit.
3. **PostgreSQL 15** stores CDRs in a `RANGE`-partitioned `cdr` table keyed by `start_time`, with a default partition so the example works for current dates.
4. **Load simulator (`cmd/simulator`)** spawns one goroutine per virtual user, reserves funds, sleeps for a simulated call duration, and ends the call. It writes to Redis directly using equivalent inline Lua scripts and bypasses the HTTP API.

The result is a working, locally verifiable pipeline rather than a diagram-only design: a call reserves funds, settles them, emits a CDR through Redis Streams, and a worker persists it to PostgreSQL.

## Live Demo / Sample Output

There is **no hosted live demo** and no real homepage URL associated with this repository. Run it locally with the [Quick Start](#quick-start); the complete transcript is in [docs/examples.md](docs/examples.md).

The output below was captured on 2026-12-16 from the final revision using `docker compose` on default ports, Go 1.26.7 on Windows, `redis:7-alpine` (Redis 7.4.12), and `postgres:15-alpine` (PostgreSQL 15.20). UUIDs, timestamps, durations, and costs vary between runs.

```text
$ curl -s -X POST http://localhost:8080/call/start \
    -H 'Content-Type: application/json' \
    -d '{"caller_id":"alice","callee_id":"bob","rate":2.5}'
{"session_id":"5127e2d1-a92f-46ae-b9a6-ab66183b2b41","caller_id":"alice","callee_id":"bob","rate":2.5,"started_at":"2026-12-16T08:46:17.400237Z","max_cost":25}

$ docker compose exec -T redis redis-cli GET balance:alice
75

# ... about 3 seconds later ...
$ curl -s -X POST http://localhost:8080/call/end \
    -H 'Content-Type: application/json' \
    -d '{"session_id":"5127e2d1-a92f-46ae-b9a6-ab66183b2b41"}'
{"session_id":"5127e2d1-a92f-46ae-b9a6-ab66183b2b41","caller_id":"alice","callee_id":"bob","start_time":"2026-12-16T08:46:17Z","end_time":"2026-12-16T08:46:20.2200277Z","duration_sec":3,"cost":0.125,"rate_applied":2.5}

$ docker compose exec -T redis redis-cli GET balance:alice
99.875
```

A worker log and the resulting PostgreSQL row from the same run:

```text
$ docker compose exec -T postgres psql -U user -d billing \
    -c "SELECT caller_id, callee_id, duration_seconds, cost, rate_applied, tableoid::regclass AS partition FROM cdr;"
 caller_id | callee_id | duration_seconds |  cost  | rate_applied |  partition
-----------+-----------+------------------+--------+--------------+-------------
 alice     | bob       |                3 | 0.1250 |       2.5000 | cdr_default
(1 row)

# worker stderr
2026/12/16 02:46:16 Worker started, waiting for CDRs...
2026/12/16 02:46:20 Processed 1 CDRs
```

The simulator was also run with `-users 2 -calls 1 -short-ratio 1.0`; it finished in 34.04 s (the simulated call durations were 10–59 s) and the worker persisted two more CDRs (`user-1000`: 0.9540, `user-1001`: 0.6418), leaving `XLEN cdr_stream = 3` and a consumer group with `pending 0`, `lag 0`. See [docs/examples.md](docs/examples.md) for the full sequence.

## Architecture

![Architecture diagram](assets/architecture.svg)

At a glance:

- **Clients → Go API**: JSON over HTTP. The API owns validation, session orchestration, and HTTP status codes.
- **Go API → Redis (Lua)**: atomic balance reservation and settlement. The API never writes CDRs to PostgreSQL directly.
- **Redis → Go Worker**: `cdr_stream` is consumed through the `billing_workers` consumer group; the worker batches, transacts, and acknowledges after commit.
- **Go Worker → PostgreSQL**: inserts into the partitioned `cdr` table; malformed stream payloads are acked and dropped.
- **Simulator → Redis**: direct Lua calls plus `XADD`, bypassing the HTTP API.

For the data model, request flows, failure semantics, and a source map, see [docs/architecture.md](docs/architecture.md).

## Key Features

- **Atomic balance reservations and refunds** with Redis Lua scripts, preventing concurrent overspend in a single round trip.
- **Session lifecycle with TTL**: call state is stored under `session:<session_id>` for 24 hours and deleted when the call ends.
- **Asynchronous CDR delivery** through Redis Streams (`cdr_stream`) and a consumer group (`billing_workers`).
- **Batched PostgreSQL writes**: one transaction per batch, prepared inserts, duplicate-safe `ON CONFLICT (session_id, start_time) DO NOTHING`, and `XACK` after commit.
- **Partitioned cold storage** for CDRs with a composite primary key, caller/time indexes, and a default partition.
- **Input validation** (non-empty caller/callee, positive finite rate) with clear HTTP status codes: 200, 400, 402, 404, 500.
- **Graceful API shutdown** on `SIGINT`/`SIGTERM` and graceful worker loop cancellation.
- **Idempotent schema script** that works both as a Docker init script and as a repeatable migration via `make migrate`.
- **Configurable runtime** through environment variables for Redis address/password, API port, PostgreSQL URL, and worker consumer name.
- **Load simulator** for generating concurrent virtual calls with configurable users, calls per user, and short-call ratio.

## Technology Stack

| Layer | Technology | Where it is used |
|---|---|---|
| Language | Go 1.21 (module directive) | `go.mod`; built and tested locally with Go 1.26.7 |
| HTTP router | `github.com/gorilla/mux` v1.8.0 | `cmd/api` |
| Redis client | `github.com/go-redis/redis/v8` v8.11.5 | API, worker, simulator |
| PostgreSQL driver | `github.com/lib/pq` v1.10.9 | worker |
| UUIDs | `github.com/google/uuid` v1.3.0 | session IDs in API and simulator |
| Hot store | Redis 7 (`redis:7-alpine`, AOF enabled) | balances, sessions, Lua scripts, Redis Streams |
| Cold store | PostgreSQL 15 (`postgres:15-alpine`) | partitioned `cdr` table, unused `balance_history` and `invoices` tables |
| Local orchestration | Docker Compose | `docker-compose.yml`, optional `Makefile` targets |
| Client/verification tools used | `curl`, `psql`, `redis-cli` | manual smoke verification; the Go unit tests in `internal/billing` run under `go test ./...` |

## Quick Start

**Prerequisites:** Git, Go 1.21+, Docker with the Compose plugin, and `make` if you want to use the Makefile shortcuts (on Windows without `make`, use the `go run` commands). `curl`, `psql`, and `redis-cli` are optional; the examples below use `docker compose exec` for Redis/PostgreSQL commands where convenient.

```bash
git clone https://github.com/alxtikhonov/high-volume-billing-example.git
cd high-volume-billing-example

# 1. Start Redis and PostgreSQL. On a fresh PostgreSQL volume the schema in
#    internal/postgres/schema.sql is applied automatically by the container.
docker compose up -d

# Optional: re-apply the schema explicitly (it is idempotent).
make migrate
```

Run the API and the worker in separate terminals:

```bash
# Terminal 1 — HTTP API on :8080
make run-api        # or: go run ./cmd/api

# Terminal 2 — Redis Streams consumer
make run-worker     # or: go run ./cmd/worker
```

Create a caller balance (the API has no account/top-up endpoint) and exercise the two endpoints:

```bash
docker compose exec redis redis-cli SET balance:alice 100

curl -s -X POST http://localhost:8080/call/start \
  -H 'Content-Type: application/json' \
  -d '{"caller_id":"alice","callee_id":"bob","rate":2.5}'
# copy the returned session_id, wait a moment, then:

curl -s -X POST http://localhost:8080/call/end \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"<session_id from /call/start>"}'

# Inspect the persisted CDR
docker compose exec postgres psql -U user -d billing \
  -c "SELECT caller_id, callee_id, duration_seconds, cost, tableoid::regclass AS partition FROM cdr;"
```

Run the load simulator (optional third terminal):

```bash
# Default: 1000 virtual users x 50 calls each, 70% short calls (10-59 s each).
# It runs for a long time and sleeps for each simulated call's duration.
make run-simulator   # or: go run ./cmd/simulator

# Faster demonstration run:
go run ./cmd/simulator -users 2 -calls 1 -short-ratio 1.0
```

`docker compose up -d` creates Redis on `localhost:6379` and PostgreSQL on `localhost:5432` with the example credentials `user` / `pass` and database `billing`. If you already have a PostgreSQL volume created before the schema changes, run `make migrate` (or `docker compose down -v && docker compose up -d` to reset the example data; `down -v` deletes the volumes).

### Environment variables

| Variable | Used by | Default | Purpose |
|---|---|---|---|
| `REDIS_ADDR` | API, worker, simulator | `localhost:6379` | Redis address (`host:port`) |
| `REDIS_PASSWORD` | API, worker, simulator | empty | Redis password, if any |
| `REDIS_POOL_SIZE` | API | `500` | Redis connection pool size in the API |
| `API_PORT` | API | `8080` | HTTP listen port |
| `POSTGRES_URL` | worker | `postgres://user:pass@localhost:5432/billing?sslmode=disable` | PostgreSQL DSN |
| `CONSUMER_NAME` | worker | `worker-1` | Redis Streams consumer name; set a unique value per worker instance |

The API, worker, and simulator connect to Redis at startup and will stop with an error if Redis is unreachable; the worker also stops if PostgreSQL is unreachable.

## Performance Benchmarks

**No verified throughput benchmark results are published in this repository.** The "10,000+ transactions per second" figure comes from the original project description and README as a design goal; it has not been measured by a benchmark harness checked into this repository.

What *was* run locally is a functional smoke test, not a benchmark:

- One API call (reserve, wait ~3 s, end) produced one CDR.
- Two simulator users × one call each ran for 34.04 s wall-clock because each simulated call sleeps for 10–59 seconds; the worker persisted both CDRs.
- The 3-message stream was fully acknowledged (`pending 0`, `lag 0`).

The included simulator is useful for exercising concurrency and correctness, but it is not a throughput benchmark: it sleeps for each simulated call's duration, has no latency/throughput reporting, and staggers users by 10 ms. [docs/benchmarks.md](docs/benchmarks.md) explains why, lists the factors that would bound throughput in this design, and describes how to run a real benchmark. Please treat any performance figure that is not backed by a reproducible benchmark run as unverified.

## Testing

### Automated tests

`internal/billing/call_test.go` holds unit tests for the parts that need no Redis or PostgreSQL: `StartCall`/`EndCall` request validation and `CDR` decoding of both timestamp formats (RFC 3339 from the API, Unix seconds from the Lua scripts). `go test ./...` runs them (and the `ci` workflow does so on push and pull request); the other packages still report `[no test files]`, and integration tests against Redis/PostgreSQL are not there yet.

### What was executed for this revision

Environment: Windows, Go 1.26.7, Docker 29.10.1, Redis 7.4.12 (`redis:7-alpine`), PostgreSQL 15.20 (`postgres:15-alpine`); date 2026-12-16. Commands were run from the repository root.

| Check | Result |
|---|---|
| `gofmt -l .` | no output (all Go files formatted) |
| `go build ./...` | exit 0 |
| `go vet ./...` | exit 0 |
| `go test ./...` | exit 0; `internal/billing` unit tests pass, other packages report `[no test files]` |
| `docker compose up -d` on a fresh volume | Redis and PostgreSQL started; schema applied automatically; all 10 relations present, including `cdr_default` |
| Re-apply `schema.sql` with `psql -v ON_ERROR_STOP=1` | exit 0; idempotent |
| API smoke flow under Compose on default ports | `/health` 200, `/call/start` 200, `/call/end` 200; 1 CDR persisted in `cdr_default` |
| Error-path checks (separate run, services on non-default ports) | invalid rate → 400; insufficient funds → 402; unknown session and already-ended session → 404 |
| Simulator under Compose (`-users 2 -calls 1 -short-ratio 1.0`) | 2 CDRs persisted; `XLEN cdr_stream = 3`; consumer group `pending 0`, `lag 0` |
| `make` targets | **not executed** — `make` was not installed in the verification environment; the equivalent `go run`/`go build` and `docker compose` commands were executed instead |

Full transcript and reproduction details are in [docs/examples.md](docs/examples.md). The Redis/PostgreSQL checks in this table are manual; the unit tests run under `go test ./...` in CI.

## Design Decisions & Trade-offs

- **Redis + Lua on the hot path instead of PostgreSQL transactions for balances.** A single Lua script executes atomically in Redis, giving the balance check and reservation a tight race-free critical section without touching the relational database on every request. The cost is that the authoritative balance lives in Redis; durability depends on Redis persistence/replication, which the Compose file configures only as a single AOF-enabled node. The scripts also reference `session:` and `cdr_stream` keys by name rather than passing every key via `KEYS`, so this design is not Redis Cluster-safe as written.
- **Reserve a maximum, then refund the difference.** `POST /call/start` reserves `rate × 10` minutes of talk time; `/call/end` refunds `maxCost − actualCost` when positive. This is simple and prevents unbounded spending, but it over-reserves credit during a call, does not charge extra if a call exceeds 10 minutes, and never refunds reservations for calls that are never ended (the 24-hour session TTL only removes state).
- **Floating-point money in the pipeline.** Rates and costs are Go `float64`, Lua arithmetic uses `INCRBYFLOAT`, and PostgreSQL stores `DECIMAL(10,4)`. Fractional rates therefore work (the reservation step uses `INCRBYFLOAT` with a negated amount rather than integer-only `DECRBY`), but binary floating-point arithmetic is a poor fit for money at scale. Production billing would use integer minor units or decimal arithmetic end to end.
- **Redis Streams for decoupling and delivery bookkeeping.** `XADD` on call end keeps the API independent of PostgreSQL availability and latency. The consumer group gives at-least-once-style tracking and lets multiple workers share the stream, at the cost of eventual consistency, possible duplicate redelivery (handled by the primary key plus `ON CONFLICT DO NOTHING`), and extra consumer-group failure modes. Acknowledgement happens after the batch transaction commits; malformed messages are acknowledged and dropped.
- **Batched worker transactions.** Inserting up to 100 CDRs in one transaction amortizes commit overhead. A failure rolls back the whole batch; the affected messages remain pending, and this codebase does not implement pending-message reclamation or a dead-letter path (see [Known Limitations](#known-limitations)).
- **A partitioned `cdr` table with a default partition.** Range partitioning on `start_time` supports time-based retention and index pruning. The schema includes example monthly partitions for January–June 2024 plus a `cdr_default` partition so current-date inserts succeed; the helper function `create_cdr_partition()` exists but is not scheduled, so production use needs partition automation.
- **Two wire formats for CDR timestamps.** The Lua scripts publish Unix-second timestamps to the stream, while the HTTP API returns RFC 3339 timestamps. `billing.CDR` implements `UnmarshalJSON` to accept both, which keeps the worker tolerant of the Lua-produced payload without changing the Redis data format. The trade-off is a little extra decoding code and an easy place for format drift if the stream schema evolves.
- **Simulator bypasses the API.** The simulator runs its own inline copies of the Lua scripts and writes directly to Redis, so it can generate thousands of concurrent simulated calls without an HTTP client bottleneck. The cost is duplicated logic (it can drift from `internal/billing/scripts.go`) and a test path that does not exercise HTTP routing or validation. Its call durations are real sleeps, so it is not a throughput benchmark.
- **Client-supplied rate and no authentication.** The API accepts `rate` in the request body and has no auth, rate limiting, or rate-plan lookup. That keeps the example focused on concurrency and persistence; a production system must determine prices server-side and authenticate/authorize callers. Offline rating/reconciliation is the problem domain of [`cdr_billing`](https://github.com/alxtikhonov/cdr_billing).
- **Plain HTTP JSON and minimal observability.** Success responses are JSON, errors are plain text, and there are no metrics, traces, or structured logs. That is adequate for a readable example, not for operating a service.

## Known Limitations

- **No `LICENSE` file.** The repository has no license (GitHub reports no license), so reuse is not granted by implication; see [License](#license).
- **Not production-ready security.** No authentication, authorization, TLS, rate limiting, or request-body size limits. Any caller can start a call for any caller ID; the rate is supplied in the request and not validated against a rate deck.
- **Floating-point money.** Go `float64` + Lua `INCRBYFLOAT` + PostgreSQL `NUMERIC(10,4)` can accumulate rounding differences; there is no currency handling beyond an implicit "per minute" rate.
- **Calls longer than 10 minutes are underbilled by the API.** `maxCost` is fixed at `rate × 10` and the end-call script only applies a refund when `maxCost > actualCost`; there is no additional debit when the actual cost exceeds the reservation.
- **Abandoned calls lose their reservation.** If `/call/end` is never called, the session key expires after 24 hours, but the reserved amount is never returned to the balance and no reconciliation job exists.
- **`/call/end` is not idempotent.** A second end request (or a retry after a lost response) returns `404 session not found`, indistinguishable from an unknown session, even though the CDR was emitted by the first call.
- **No worker recovery for pending messages.** Messages are read with `XREADGROUP ... >` only. A rolled-back batch leaves its messages pending; malformed payloads are logged and acked; there is no `XAUTOCLAIM`/`XCLAIM` loop, retry backoff, or dead-letter stream. A worker crash or database failure can strand CDRs in the pending entries list until an operator intervenes.
- **Duplicate suppression depends on the `(session_id, start_time)` primary key.** The same session ID with a different `start_time` would not be deduplicated by `ON CONFLICT`.
- **PostgreSQL column limits.** `caller_id` and `callee_id` are `VARCHAR(20)` and `session_id` is `UUID`; longer IDs, non-UUID session IDs, or missing partitions cause worker insert failures that roll back the batch. Billing month/amount columns in the unused invoice table are also narrow for arbitrary currencies.
- **Partition maintenance is manual.** Only January–June 2024 monthly partitions plus `cdr_default` exist; `create_cdr_partition()` is defined but never invoked by the application. Relying on the default partition indefinitely complicates later partition attachment and retention.
- **Unused schema objects.** `balance_history`, `invoices`, and `create_cdr_partition()` exist in `schema.sql` but are not written, read, or scheduled by the Go code. There is no migration tool; Compose applies the schema only to a fresh volume.
- **Single-node Redis.** The Compose setup runs one Redis instance with AOF; there is no replication, Sentinel, or cluster. Because the Lua scripts create/write `session:*` and `cdr_stream` keys that are not declared in `KEYS`, the scripts are not safe on Redis Cluster.
- **Stream and group names are hardcoded.** `cdr_stream` and `billing_workers` are constants across the API, worker, and simulator; only the consumer name and connections are configurable. Multiple workers must each get a unique `CONSUMER_NAME`.
- **The simulator is not a benchmark driver.** It duplicates Lua logic, bypasses the HTTP API, sleeps for real call durations, and reports only start/end log lines. It does not measure latency, error rates, or throughput.
- **No integration tests or published benchmark results.** CI runs the `internal/billing` unit tests, but Redis/PostgreSQL flows are only covered by the manual local run documented in [Testing](#testing) and [docs/examples.md](docs/examples.md). The "10,000+ TPS" description is a design target, not a verified figure.
- **No hosted demo.** There is no live deployment or real homepage URL; the repository metadata should not advertise one until one exists.

## Project Structure

```text
.
├── cmd/
│   ├── api/main.go            # HTTP API: /call/start, /call/end, /health
│   ├── worker/main.go         # Redis Streams consumer entry point
│   └── simulator/main.go      # load simulator (direct Redis path)
├── internal/
│   ├── billing/
│   │   ├── call.go            # StartCall/EndCall, validation, CDR decoding
│   │   ├── models.go          # placeholder (types live in call.go)
│   │   └── scripts.go         # atomic Lua scripts
│   ├── postgres/
│   │   ├── client.go          # database/sql connection pool
│   │   └── schema.sql         # partitioned schema (idempotent)
│   ├── redis/client.go        # Redis client with startup ping
│   └── worker/processor.go    # stream consumer, batch transaction, XACK
├── assets/
│   ├── architecture.svg       # architecture diagram
│   └── cover.png              # README cover image
├── docs/
│   ├── architecture.md        # flows, data model, failure semantics
│   ├── benchmarks.md          # benchmark status and methodology
│   └── examples.md            # verified command transcript
├── docker-compose.yml         # Redis 7 + PostgreSQL 15
├── Makefile                   # convenience targets (tabs required)
├── go.mod / go.sum
├── .gitignore
└── README.md
```

## Roadmap

Natural next steps for this example, in roughly increasing order of scope:

- [ ] Add Go unit tests (request validation, CDR time decoding, Lua-script behavior via an embedded/mini Redis test server) and Docker-backed integration tests, wired into a CI workflow.
- [ ] Build a reproducible load generator that exercises the HTTP API with many concurrent virtual calls, and publish measured results (throughput, latency percentiles, error rate, worker lag) with hardware and configuration details in [docs/benchmarks.md](docs/benchmarks.md).
- [ ] Move monetary values to integer minor units (or a decimal type) across Go, Lua, and PostgreSQL to eliminate floating-point rounding.
- [ ] Add server-side rate plans and authentication; stop accepting caller-supplied rates from the request.
- [ ] Make `/call/end` idempotent with retry-safe responses, and add session expiry/reconciliation for calls that are never ended.
- [ ] Add a pending-message recovery loop (`XAUTOCLAIM`), retry/backoff, and a dead-letter stream; expose processing metrics.
- [ ] Abstract and schedule partition creation (for example `pg_partman` or a cron job); implement `balance_history`/`invoices` or remove them from the schema; add a migration tool.
- [ ] Make stream/group names configurable and verify Redis Cluster compatibility (declare all keys via `KEYS`).
- [ ] Add a hosted live demo only if a real, stable URL is available; add a `LICENSE` and `CONTRIBUTING.md` if the owner chooses to.

## License

**No license is currently granted for this repository.** There is no `LICENSE` file, and GitHub reports no license for it. The original README contained no license section. Under default copyright rules, others may not reuse, modify, or distribute the code without permission from the copyright owner. If you are the owner and intend to allow reuse, add a `LICENSE` file (for example MIT, as in [`cdr_billing`](https://github.com/alxtikhonov/cdr_billing)); that decision is intentionally left to the owner. The MIT license of `cdr_billing` applies only to that repository, not to this one.
