# jobqueue

A small distributed job queue / scheduler in Go, in the spirit of Sidekiq, Celery and
Temporal's task execution layer. **Postgres** is the source of truth, **Redis** carries
the hot ready-queues, and any number of stateless **workers** pull and run jobs.

Status: **Phase 1 (core loop)**. See the known gaps at the bottom.

## Run it

```bash
go mod tidy                      # first time only: generates go.sum
make up                          # postgres + redis + api (:8080) + 1 worker
make scale N=5                   # 5 workers
```

Or locally without Docker (needs Postgres 13+ and Redis 6.2+):

```bash
export DATABASE_URL='postgres://jobqueue:jobqueue@localhost:5432/jobqueue?sslmode=disable'
export REDIS_ADDR=localhost:6379
go run ./cmd/api &
go run ./cmd/worker &
```

Migrations run automatically on startup (`AUTO_MIGRATE=false` to disable).

## Try it

```bash
# submit
curl -s -XPOST localhost:8080/v1/jobs -d '{"type":"echo","payload":{"msg":"hi"}}'

# a job that fails twice, then succeeds (retried immediately in phase 1)
curl -s -XPOST localhost:8080/v1/jobs -d '{"type":"flaky","payload":{"fail_times":2},"max_attempts":5}'

# safe-to-retry submission: same key => same job, never a second one
curl -s -XPOST localhost:8080/v1/jobs -H 'Idempotency-Key: order-42' -d '{"type":"echo"}'

curl -s localhost:8080/v1/jobs/<id>            # status, attempt, last_error, result
curl -s localhost:8080/v1/jobs/<id>/events     # full transition history
curl -s 'localhost:8080/v1/jobs?status=DEAD'   # the dead-letter set
curl -s -XPOST localhost:8080/v1/jobs/<id>/cancel
curl -s localhost:8080/v1/stats
```

| Endpoint | Purpose |
|---|---|
| `POST /v1/jobs` | Submit. Body: `type` (required), `queue`, `payload`, `max_attempts` (default 3), `idempotency_key`. 201 new, 200 replay of an existing key. |
| `GET /v1/jobs` | List; filters `status`, `queue`, `limit`. |
| `GET /v1/jobs/{id}` | One job. |
| `GET /v1/jobs/{id}/events` | State-transition log. |
| `POST /v1/jobs/{id}/cancel` | Cancel before it starts running (409 otherwise). |
| `GET /v1/stats` | Per-queue counts by status plus Redis depth. |
| `GET /healthz` | Checks Postgres and Redis. |

Built-in demo handlers: `echo`, `sleep` (`{"seconds":3}`), `fail`, `flaky` (`{"fail_times":N}`).
Add your own in `cmd/worker/main.go` with `reg.Register("send_email", handler)`.

## How it works

```
POST /v1/jobs ──► Postgres (jobs row, status QUEUED, event logged) ──► Redis LPUSH id
                                                                          │
worker: BLMOVE ready list ─► its own processing list ◄────────────────────┘
        │
        ├─ Claim:    UPDATE ... SET RUNNING, attempt+1 WHERE status='QUEUED'   (1 winner)
        ├─ run handler
        └─ Complete / Fail: UPDATE ... WHERE status='RUNNING' AND attempt=$n AND locked_by=$me
                            then LREM from the processing list (ack)
```

Guarantees and the reasoning behind them:

- **At-least-once delivery.** An ID is only removed from the worker's processing list after
  the outcome is written to Postgres.
- **No duplicate execution.** Redis may deliver an ID more than once, so Postgres decides:
  `Claim` is a conditional UPDATE that only one caller can win per attempt.
- **Fencing.** `Complete`/`Fail` match on `(status, attempt, locked_by)`. A slow or zombie
  worker whose job was handed to someone else gets `ErrStaleAttempt` and its result is dropped.
- **No duplicate submission.** A unique index on `idempotency_key`.
- **Backpressure.** A worker takes a concurrency slot before it pops, so it never holds
  more jobs than it can run.
- **Graceful shutdown.** On SIGTERM a worker stops pulling, lets in-flight jobs finish
  (`SHUTDOWN_TIMEOUT_SECONDS`), then cancels the rest.
- **Audit trail.** Every transition is a row in `job_events`.

Handlers must be idempotent. At-least-once plus fencing narrows duplicates but cannot
remove side effects that already happened.

## Configuration

| Variable | Default |
|---|---|
| `DATABASE_URL` | `postgres://jobqueue:jobqueue@localhost:5432/jobqueue?sslmode=disable` |
| `REDIS_ADDR` / `REDIS_PASSWORD` / `REDIS_DB` | `localhost:6379` / empty / `0` |
| `HTTP_ADDR` (api) | `:8080` |
| `WORKER_QUEUES` | `default` (comma separated) |
| `WORKER_CONCURRENCY` | `10` |
| `LEASE_SECONDS` | `60` |
| `SHUTDOWN_TIMEOUT_SECONDS` | `30` |
| `AUTO_MIGRATE` | `true` |

## Tests

```bash
make test        # unit tests
make test-e2e    # real Postgres + Redis: retries/DLQ, idempotency, duplicate delivery,
                 # fencing, cancel, 3 workers x 100 jobs exactly-once, graceful shutdown
```

## Known gaps (the phase 2 list)

These are deliberate, and the schema already has the columns for them:

1. **Crash recovery.** If a worker dies mid-job, the row stays `RUNNING` and its ID sits in
   `jq:processing:<worker>`. Phase 2 adds heartbeats that extend `lease_expires_at` and a
   reaper that requeues expired leases.
2. **Stranded rows.** If Redis is down at submit time, the job is `QUEUED` in Postgres but
   not in Redis. Phase 2 adds a reconciler that re-enqueues them.
3. **Backoff.** Failures currently retry immediately. Phase 2 moves them through
   `RETRYING` with exponential backoff and jitter, and adds DLQ replay.
4. **Per-job timeouts**, **priorities**, **scheduled/cron jobs** (`run_at` already exists)
   and a **leader-elected scheduler** come in later phases.

## Layout

```
cmd/api, cmd/worker      entrypoints
internal/job             model + state machine
internal/store           Postgres (all SQL lives here)
internal/queue           Redis ready/processing lists
internal/worker          fetch loops, claim/run/complete, handler registry
internal/api             HTTP handlers
internal/e2e             end-to-end tests
migrations               embedded SQL
deploy                   Dockerfile, docker-compose
```
