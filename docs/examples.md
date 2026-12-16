# Examples and verified transcript

This page contains runnable examples and the output captured from a local verification run of the final revision on **2026-12-16**. Environment: Windows, Go 1.26.7, Docker 29.10.1, `redis:7-alpine` (Redis 7.4.12), `postgres:15-alpine` (PostgreSQL 15.20).

> Values such as UUIDs, timestamps, random call durations, and costs differ on every run. The timestamps in HTTP responses are UTC; Go log lines show the host's local timezone.

## 1. Start the stack

```bash
git clone https://github.com/alxtikhonov/high-volume-billing-example.git
cd high-volume-billing-example
docker compose up -d
```

On a fresh volume PostgreSQL applies `internal/postgres/schema.sql` automatically. Verify:

```bash
docker compose exec -T postgres psql -U user -d billing -c "\dt"
```

```text
                  List of relations
 Schema |      Name       |       Type        | Owner
--------+-----------------+-------------------+-------
 public | balance_history | table             | user
 public | cdr             | partitioned table | user
 public | cdr_2024_01     | table             | user
 public | cdr_2024_02     | table             | user
 public | cdr_2024_03     | table             | user
 public | cdr_2024_04     | table             | user
 public | cdr_2024_05     | table             | user
 public | cdr_2024_06     | table             | user
 public | cdr_default     | table             | user
 public | invoices        | table             | user
(10 rows)
```

Start the API and worker in separate terminals:

```bash
go run ./cmd/api      # terminal 1; listens on :8080 by default
go run ./cmd/worker   # terminal 2; creates/uses consumer group billing_workers
```

The API and worker log:

```text
2026/12/16 02:46:16 API server started on port 8080
2026/12/16 02:46:16 Worker started, waiting for CDRs...
```

The API exposes no account creation or top-up endpoint. Seed a balance directly in Redis for the demo user:

```bash
docker compose exec -T redis redis-cli SET balance:alice 100
# OK
```

## 2. API example: start and end a call

```bash
curl -s -w '\nHTTP_STATUS:%{http_code}\n' http://localhost:8080/health
curl -s -X POST http://localhost:8080/call/start \
  -H 'Content-Type: application/json' \
  -d '{"caller_id":"alice","callee_id":"bob","rate":2.5}'
```

Captured output:

```text
{"status":"ok"}

HTTP_STATUS:200

{"session_id":"5127e2d1-a92f-46ae-b9a6-ab66183b2b41","caller_id":"alice","callee_id":"bob","rate":2.5,"started_at":"2026-12-16T08:46:17.400237Z","max_cost":25}

HTTP_STATUS:200
```

The call reserved `2.5 × 10 = 25` units:

```bash
docker compose exec -T redis redis-cli GET balance:alice
# 75
```

Wait about three seconds, then end the call using the `session_id` from the start response:

```bash
curl -s -X POST http://localhost:8080/call/end \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"5127e2d1-a92f-46ae-b9a6-ab66183b2b41"}'
docker compose exec -T redis redis-cli GET balance:alice
```

Captured output:

```json
{"session_id":"5127e2d1-a92f-46ae-b9a6-ab66183b2b41","caller_id":"alice","callee_id":"bob","start_time":"2026-12-16T08:46:17Z","end_time":"2026-12-16T08:46:20.2200277Z","duration_sec":3,"cost":0.125,"rate_applied":2.5}
```

```text
99.875
```

`0.125 = 2.5 × (3 / 60)`; the unused `25 − 0.125 = 24.875` is refunded, leaving `75 + 24.875 = 99.875`.

After the worker consumes the stream, the row is persisted:

```bash
docker compose exec -T postgres psql -U user -d billing \
  -c "SELECT caller_id, callee_id, duration_seconds, cost, rate_applied, tableoid::regclass AS partition FROM cdr;"
```

```text
 caller_id | callee_id | duration_seconds |  cost  | rate_applied |  partition
-----------+-----------+------------------+--------+--------------+-------------
 alice     | bob       |                3 | 0.1250 |       2.5000 | cdr_default
(1 row)
```

Worker log from the same run:

```text
2026/12/16 02:46:16 Worker started, waiting for CDRs...
2026/12/16 02:46:20 Processed 1 CDRs
```

## 3. Error responses

These checks were captured in a separate local run of the same binaries with services on non-default ports. They reflect the API's behavior:

```bash
# Invalid request: rate must be positive
curl -s -w '\nHTTP_STATUS:%{http_code}\n' -X POST http://localhost:8080/call/start \
  -H 'Content-Type: application/json' \
  -d '{"caller_id":"alice","callee_id":"bob","rate":0}'
```

```text
invalid request: caller_id, callee_id and a positive finite rate are required

HTTP_STATUS:400
```

```bash
# Insufficient funds: balance 1.00, rate 2.5 reserves 25
docker compose exec -T redis redis-cli SET balance:broke 1.00
curl -s -w '\nHTTP_STATUS:%{http_code}\n' -X POST http://localhost:8080/call/start \
  -H 'Content-Type: application/json' \
  -d '{"caller_id":"broke","callee_id":"bob","rate":2.5}'
```

```text
insufficient funds

HTTP_STATUS:402
```

```bash
# Unknown session
curl -s -w '\nHTTP_STATUS:%{http_code}\n' -X POST http://localhost:8080/call/end \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"00000000-0000-0000-0000-000000000000"}'

# Ending an already-ended call returns the same 404
curl -s -w '\nHTTP_STATUS:%{http_code}\n' -X POST http://localhost:8080/call/end \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"dc8cf68d-9929-4b10-a422-69917ee968ab"}'
```

```text
session not found

HTTP_STATUS:404
```

Success responses are JSON; error responses are plain text (`http.Error`).

## 4. Load simulator example

Use small flags for a quick demo; the defaults (`1000` users × `50` calls) run for a long time because every simulated call sleeps for its full duration.

```bash
go run ./cmd/simulator -users 2 -calls 1 -short-ratio 1.0
```

Captured output (under Compose defaults, after the API example above):

```text
2026/12/16 02:46:45 Starting simulation with 2 users, 1 calls each
2026/12/16 02:47:19 Simulation completed in 34.0350797s
```

The simulator seeds `balance:user-N = 100`, starts one goroutine per user, and writes CDRs directly to `cdr_stream` with inline Lua scripts (it does not use the HTTP API). Its simulated call durations were 10–59 seconds, so the 34 s wall time is dominated by sleeping.

Worker output while the simulator ran (the worker batches and polls every 5 seconds when idle, so persistence can lag the call end):

```text
2026/12/16 02:46:43 Worker started, waiting for CDRs...
2026/12/16 02:47:08 Processed 1 CDRs
2026/12/16 02:47:20 Processed 1 CDRs
```

Inspect stream and table state:

```bash
docker compose exec -T redis redis-cli XLEN cdr_stream
docker compose exec -T redis redis-cli XINFO GROUPS cdr_stream
docker compose exec -T postgres psql -U user -d billing \
  -c "SELECT caller_id, count(*) AS cdr_count, round(sum(cost),4) AS total_cost, tableoid::regclass AS partition FROM cdr GROUP BY caller_id, tableoid ORDER BY caller_id;"
```

```text
3

name
billing_workers
consumers
1
pending
0
last-delivered-id
1797410839920-0
entries-read
3
lag
0

 caller_id | cdr_count | total_cost |  partition
-----------+-----------+------------+-------------
 alice     |         1 |     0.1250 | cdr_default
 user-1000 |         1 |     0.9540 | cdr_default
 user-1001 |         1 |     0.6418 | cdr_default
(3 rows)
```

`pending 0` and `lag 0` mean every stream entry had been delivered and acknowledged at the time of inspection. `XLEN` is 3 because one CDR came from the API example and two from the simulator.

## 5. Schema re-apply

The schema is idempotent. Re-applying it with `psql -v ON_ERROR_STOP=1` exits 0 and prints notices for existing relations:

```bash
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U user -d billing < internal/postgres/schema.sql
```

If `psql` on the host (or `make migrate`) is used, make sure the input redirection is supported by your shell. PowerShell does not support `<`; use the `docker compose exec` form with a pipe or run it from a POSIX shell.

## 6. Cleanup

Stop the API and worker processes (`Ctrl+C`), then remove the Compose containers and volumes:

```bash
docker compose down -v
```

`-v` deletes the example Redis and PostgreSQL data. Omit it if you want to keep them.

## Notes

- Interactive Windows PowerShell users may prefer `curl.exe` (to avoid the `curl` alias for `Invoke-WebRequest`) and should quote JSON bodies with single quotes as shown, or use `Invoke-RestMethod`.
- The simulator and API must use the same Redis that the worker reads. The defaults assume Compose services on `localhost:6379` and `localhost:5432`.
- For architecture details and failure semantics see [architecture.md](architecture.md); for benchmark status and methodology see [benchmarks.md](benchmarks.md).
