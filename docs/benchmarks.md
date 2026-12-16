# Benchmarks

## Status: no published throughput results

This repository does **not** currently contain verified benchmark results. There is no benchmark harness, no results file, and no CI job that measures performance.

The original repository README and description say the example is for handling **10,000+ transactions per second** in a billing system. That is a design goal from the original project text, not a measured result verified here. Do not quote it as a benchmark without a reproducible run.

## What was actually run

On 2026-12-16, the final revision was checked locally on Windows with Go 1.26.7, Docker 29.10.1, Redis 7.4.12 (`redis:7-alpine`), and PostgreSQL 15.20 (`postgres:15-alpine`):

- **Functional API scenario (under `docker compose` defaults):** one `POST /call/start`, a wait of about 3 seconds, one `POST /call/end`. The worker persisted one CDR. This validates correctness, not throughput.
- **Functional simulator scenario (under `docker compose` defaults):** `go run ./cmd/simulator -users 2 -calls 1 -short-ratio 1.0` reported `Simulation completed in 34.0350797s`, and the worker persisted two CDRs. The elapsed time is dominated by the simulated call durations (10–59 seconds each, slept in real time), not by system capacity.
- **Earlier manual setup (services on non-default ports):** three simulator users × one call persisted three CDRs alongside one API CDR; error paths 400/402/404 were also exercised. No latency or throughput instrumentation was used.

These are functional smoke checks. They do not establish a transactions-per-second rate, latency distribution, or scalability limit.

## Why the bundled simulator is not a benchmark

`cmd/simulator` is a workload generator, not a measurement tool:

- Each virtual call sleeps for its simulated duration (10–59 s for short calls, 120–419 s for long calls) before ending.
- Users are started with a 10 ms stagger and each user executes its calls sequentially.
- It reports only `Starting simulation...` and `Simulation completed in ...`; it collects no request latency, error counts, or per-operation rates.
- It writes directly to Redis with its own inline Lua scripts, bypassing the HTTP API entirely. An HTTP-path benchmark cannot be derived from it.
- It runs on whatever local Docker/desktop environment is used; results would not be comparable across machines without a fixed environment description.

Its useful purpose is generating concurrent sessions to verify reserve/refund/stream/worker behavior under more interleaving than a single manual call.

## How to run the simulator

```bash
go run ./cmd/simulator -users 2 -calls 1 -short-ratio 1.0
```

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-users` | `1000` | Number of virtual users (goroutines) |
| `-calls` | `50` | Calls each user makes sequentially |
| `-short-ratio` | `0.7` | Probability that a call lasts 10–59 s instead of 120–419 s |

The simulator seeds `balance:user-1000...` with 100 units and publishes CDRs to `cdr_stream`. A full default run (1000 users × 50 calls with real sleeps) is intentionally long; use small values for demos. Inspect progress with `docker compose exec redis redis-cli XLEN cdr_stream` and the worker logs.

## What a real benchmark should measure

A useful benchmark for this design would report, at minimum:

- **Scope:** API-only transaction rate (start and end requests handled) versus end-to-end CDR persistence rate (worker rows committed per second), separately.
- **Load model:** open-loop arrival rate or closed-loop concurrency, stated explicitly; number of concurrent clients; ramp-up, warm-up, and measurement duration.
- **Throughput:** successful `/call/start` and `/call/end` requests per second, plus error status counts (especially 402/404/500) and timeouts.
- **Latency:** p50, p90, p95, p99, and max for start and end requests, measured client-side.
- **Backlog and correctness:** stream length, consumer-group pending count and lag, worker insert rate, CDR row counts matching expected completions, and balance reconciliation checks.
- **Environment:** CPU/memory limits for Redis, PostgreSQL, API, worker, and load generator; Go version; Redis/PostgreSQL versions; storage; Docker/VM/OS; whether processes share a host.
- **Configuration:** `REDIS_POOL_SIZE`, API and worker replica counts, `CONSUMER_NAME` uniqueness, batch size (currently hardcoded to 100), PostgreSQL indexes/partitioning, Redis persistence settings.
- **Repetitions:** multiple runs with variance or confidence intervals rather than a single best number.

Suggested load tools include k6, wrk2, hey, or a small Go HTTP client that pre-seeds balances. Note that each started call reserves `rate × 10` units, so load tests must seed sufficient balance or end calls promptly; otherwise `402 insufficient funds` responses will dominate. The bundled simulator sleeps for call durations and is not a substitute for such a harness.

## Likely limiting factors in the current design

The following are code-level observations, **not measurements**:

- Redis is a single instance, and each start/end request executes one Lua script there; Redis command execution is serialized.
- Starting a call requires a balance key that already exists, and each reservation holds ten minutes' worth of funds until the call ends.
- The API performs an extra `GET` of the session before the end-call Lua script (the script also re-reads it).
- The worker processes one batch transaction at a time per process, up to 100 messages, with a 5 s blocking read when idle.
- The `cdr` table uses a default partition plus fixed 2024 partitions, and inserts are single-row `INSERT ... ON CONFLICT` executions within the batch transaction.
- The Go HTTP server has no explicit connection limits or tuning; Docker Compose runs each service as one container.

Any future benchmark results should be added here with the command, environment, and raw data so they can be reproduced. Until then, treat the throughput capacity of this example as unverified.
