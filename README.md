# Durable Job Queue

A PostgreSQL-backed asynchronous job queue built with Python 3.11, FastAPI,
SQLAlchemy 2 async, Alembic, and Docker Compose. PostgreSQL is the durable
source of truth for submissions, worker claims, attempts, retry state, and dead
letters.

## Architecture

```mermaid
flowchart LR
    Client -->|POST /jobs| API[FastAPI API]
    API -->|insert and commit| DB[(PostgreSQL)]
    Client -->|GET /jobs/id, /stats, /health| API
    Worker[Worker process] -->|claim with FOR UPDATE SKIP LOCKED| DB
    Worker --> Handler[Registered handler]
    Handler -->|result or failure| DB
    Worker -->|process and job heartbeats| DB
    Worker --> Recovery[Expired lease recovery]
    Recovery -->|RETRY or DEAD| DB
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

Errors use one envelope and a response correlation ID:

```json
{
  "error": {
    "code": "invalid_request",
    "message": "Request validation failed",
    "details": [
      {"location": "body.name", "message": "name must not be empty", "code": "value_error"}
    ]
  },
  "request_id": "generated-correlation-id"
}
```

Validation responses omit submitted values. The `X-Request-ID` response header
matches the ID in the error body and corresponding JSON log event.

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

The worker fails fast when the module is unset or registers no handlers. This
prevents a default worker from consuming jobs it cannot execute.

Worker flow:

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as PostgreSQL
    participant H as Handler
    W->>DB: Upsert worker heartbeat
    W->>DB: Recover expired RUNNING jobs
    W->>DB: Claim due job (SKIP LOCKED)
    DB-->>W: RUNNING job and owner
    W->>DB: Insert attempt and increment attempts
    W->>H: Execute payload
    par Lease refresh
        W->>DB: Refresh job and worker heartbeat
    and Handler execution
        H-->>W: Result or exception
    end
    alt Handler succeeds
        W->>DB: Save result, finish attempt, mark SUCCEEDED
    else Handler fails and attempts remain
        W->>DB: Finish attempt, set RETRY and run_at
    else Attempts exhausted
        W->>DB: Finish attempt, create dead letter, mark DEAD
    end
```

Retry flow:

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> RUNNING: atomic claim
    RUNNING --> SUCCEEDED: handler returns
    RUNNING --> RETRY: handler fails, attempts remain
    RETRY --> RUNNING: due retry claimed
    RUNNING --> DEAD: attempts exhausted or worker lease expires at limit
```

On a handler exception, the worker records the failure and schedules
exponential backoff. When attempts are exhausted, it stores the final error and
payload in the dead-letter table. A crashed worker leaves a `RUNNING` lease;
recovery closes its unfinished attempt and requeues or dead-letters it.

Retry delay is `RETRY_BASE_DELAY_SECONDS * 2 ** (attempt - 1)`. Current retry
backoff has no jitter or maximum cap. A worker interrupted while executing is
recovered after the heartbeat timeout; execution can therefore happen again.

## Local setup

Requirements: Python 3.11, [uv](https://docs.astral.sh/uv/), and PostgreSQL 15.

```powershell
uv sync --locked --all-groups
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

| Setting | Purpose | Default |
| --- | --- | --- |
| `APP_NAME` | API title | `Durable Job Queue` |
| `ENVIRONMENT` | Deployment environment | `development` |
| `LOG_LEVEL` | Structured log threshold (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`) | `INFO` |
| `DATABASE_URL` | Async PostgreSQL connection URL | Local Compose database |
| `MAX_ATTEMPTS` | Per-job execution attempt limit | `3` |
| `RETRY_BASE_DELAY_SECONDS` | First exponential retry delay | `1.0` |
| `WORKER_POLL_INTERVAL_SECONDS` | Idle worker polling interval | `1.0` |
| `WORKER_HEARTBEAT_INTERVAL_SECONDS` | Worker/job lease refresh cadence | `10.0` |
| `WORKER_TIMEOUT_SECONDS` | Lease expiry and active-worker window | `60.0` |
| `WORKER_HANDLER_MODULE` | Module exporting `register_handlers(registry)` | unset |

`WORKER_HEARTBEAT_INTERVAL_SECONDS` must be less than
`WORKER_TIMEOUT_SECONDS`. The sample credentials in Compose are for local
development; provide managed secrets and network controls in a deployment.
Request, handler outcome, and worker lifecycle events are emitted as structured
JSON to stdout. Database and unexpected API failures return sanitized error
responses; internal details remain in server logs.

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

`uv.lock` pins resolved dependencies. CI and Docker use locked dependency syncs,
so dependency changes should update both `pyproject.toml` and `uv.lock`.

See [DESIGN.md](DESIGN.md) for design assumptions and open questions, and
[LIMITATIONS.md](LIMITATIONS.md) for known reliability boundaries.
