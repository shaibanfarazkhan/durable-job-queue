# Durable Job Queue

A PostgreSQL-backed asynchronous job queue built with Python 3.11, FastAPI,
SQLAlchemy 2 async, Alembic, and Docker Compose. PostgreSQL is the durable
source of truth for submissions, worker claims, attempts, retry state, and dead
letters.

## Architecture

```text
Client ──POST /jobs──> FastAPI ──transaction──> PostgreSQL
                         │                          ▲
                         ├──GET /jobs/{id}           │
                         ├──GET /stats               │
                         └──GET /health              │
                                                    │
Worker process ──SKIP LOCKED claim──> Handler ──state/heartbeat updates──┘
       │
       └──recovery scan: expired RUNNING lease -> RETRY or DEAD
```

The API, worker, and migration command run as separate Compose services. A
worker claims one due `PENDING` or `RETRY` job using
`SELECT ... FOR UPDATE SKIP LOCKED`, commits the claim, then runs the handler
outside the claim transaction. Handler outcomes are committed as success,
retry, or dead letter. A separate heartbeat task refreshes the active job lease
while a handler is running. Workers periodically scan for expired leases and
return abandoned jobs to the retry queue; exhausted jobs are dead-lettered.

Execution is at least once. A worker may complete an external side effect and
die before the database records success, so handlers should make external
effects idempotent.

## API

### Submit a job

```bash
curl -i http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"name":"email","payload":{"to":"person@example.com"},"priority":"NORMAL","idempotency_key":"mail-123"}'
```

Returns `201` with `job_id`, `status`, and `created_at`. Repeating a request
with the same idempotency key returns the existing job.

### Read job status

```bash
curl http://localhost:8000/jobs/JOB_UUID
```

Returns the current status, priority, schedule, attempts, result, last error,
and execution timestamps. Returns `404` when the ID does not exist.

### Read operational statistics

```bash
curl http://localhost:8000/stats
```

The response includes lifecycle totals, live workers, queue depth and scheduled
count, oldest queued age, average queue and processing latency, unsuccessful
attempt count, and dead-letter count. Queue latency is job creation to first
attempt start. Processing latency is average completed attempt duration.
`pending_jobs` includes `PENDING` and `RETRY`; `retry_count` counts unsuccessful
attempt records, including terminal failures. These aggregates are queried
from PostgreSQL at request time.

### Check service health

```bash
curl -i http://localhost:8000/health
```

Reports database connectivity, whether at least one worker heartbeat is fresh,
and queue depth. Returns `503` when the database is unreachable or no worker
heartbeat is within `WORKER_TIMEOUT_SECONDS`.

## Worker handlers and flow

The included worker has no built-in job handlers. Set `WORKER_HANDLER_MODULE`
to an importable Python module in the image. It must export
`register_handlers(registry)` and register async handlers by job name:

```python
from typing import Any

from app.workers.handler_registry import HandlerRegistry


async def send_email(payload: dict[str, Any]) -> dict[str, Any]:
    # Call the email provider using an idempotency key where supported.
    return {"accepted": True}


def register_handlers(registry: HandlerRegistry) -> None:
    registry.register("email", send_email)
```

Worker flow:

1. Refresh the worker process heartbeat and reclaim expired job leases.
2. Claim the highest priority due job atomically.
3. Record an attempt, execute the registered handler, and refresh the job lease
   while the handler runs.
4. Persist success or failure. On failure, schedule exponential backoff or
   create a dead-letter record once `MAX_ATTEMPTS` is reached.

Retry delay is `RETRY_BASE_DELAY_SECONDS * 2 ** (attempt - 1)`. Current retry
backoff has no jitter or maximum cap. A worker interrupted while executing is
recovered after the heartbeat timeout; execution can therefore happen again.

## Local setup

Requirements: Python 3.11, [uv](https://docs.astral.sh/uv/), and PostgreSQL 15.

```powershell
uv sync --all-groups
$env:DATABASE_URL = "postgresql+asyncpg://durable_job_queue:durable_job_queue@localhost:5432/durable_job_queue"
uv run alembic upgrade head
uv run uvicorn app.main:app --reload
```

Run a local worker from a second terminal after configuring the same database
URL and handler module:

```powershell
$env:WORKER_HANDLER_MODULE = "myapp.handlers"
uv run python -m app.workers.runner
```

## Docker Compose

Copy `.env.example` to `.env`, configure `WORKER_HANDLER_MODULE` to a module
included in the image, then start PostgreSQL, migrations, API, and worker:

```bash
docker compose up --build
```

The API listens at <http://localhost:8000>. Stop with `Ctrl+C`, then run
`docker compose down`; the named PostgreSQL volume is preserved. Compose starts
one worker by default. Scale workers with:

```bash
docker compose up --build --scale worker=4
```

Configure retry and worker behavior with `MAX_ATTEMPTS`,
`RETRY_BASE_DELAY_SECONDS`, `WORKER_POLL_INTERVAL_SECONDS`,
`WORKER_HEARTBEAT_INTERVAL_SECONDS`, and `WORKER_TIMEOUT_SECONDS`.

## Database migrations

Compose applies Alembic migrations before starting the API and worker. To
upgrade manually:

```bash
uv run alembic upgrade head
```

## Quality and stress checks

```bash
uv run ruff check .
uv run mypy app alembic tests
uv run pytest -q
```

PostgreSQL integration tests use `DURABLE_JOB_QUEUE_TEST_DATABASE_URL` and
create isolated temporary schemas. The chaos recovery test can be enabled with
`RUN_CHAOS_TESTS=1`. The 2,000-job, multi-worker randomized shutdown soak test
is opt-in with `RUN_SOAK_TESTS=1`; use a dedicated test database because it
creates a large workload.

See [DESIGN.md](DESIGN.md) for design assumptions and open questions, and
[LIMITATIONS.md](LIMITATIONS.md) for known reliability boundaries.
