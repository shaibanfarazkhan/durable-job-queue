# Durable Job Queue

An initial service foundation for a durable asynchronous job queue. Phase 2
defines the persisted job domain and repository layer. Phase 3 adds client job
submission. Worker execution, retry handling, scheduling, and job retrieval
remain out of scope. The worker service provides internal safe claims and
terminal state transitions; no worker API or polling process is exposed.

## Requirements

- Docker Engine with Docker Compose
- Optional for local development: Python 3.11 and [uv](https://docs.astral.sh/uv/)

## Run with Docker Compose

```bash
docker compose up --build
```

The API listens at <http://localhost:8000>. Check <http://localhost:8000/health>
for the liveness response. PostgreSQL data is stored in the named
`postgres_data` volume.

To stop the services, press `Ctrl+C` and run `docker compose down`. The database
volume is preserved. Copy `.env.example` to `.env` to override the Compose
defaults.

## Local development

```bash
uv sync --all-groups
uv run uvicorn app.main:app --reload
```

The local `DATABASE_URL` must point to a reachable PostgreSQL 15 instance. In
Compose, the `db` hostname is supplied automatically.

The job submission endpoint is `POST /jobs`:

```json
{
  "name": "send-email",
  "payload": {"to": "person@example.com"},
  "priority": "NORMAL",
  "idempotency_key": "request-123"
}
```

It returns HTTP 201 with `job_id`, `status`, and `created_at`. Repeating a
request with the same idempotency key returns the original job response.
`MAX_ATTEMPTS` configures the attempt limit assigned to newly submitted jobs.

## Database migrations

Compose runs `alembic upgrade head` after PostgreSQL becomes healthy and before
the API starts. The migration history keeps the original empty baseline and
adds the `jobs`, `job_attempts`, and `dead_letter_jobs` tables in the next
revision. Generate and apply later schema revisions with:

```bash
uv run alembic revision --autogenerate -m "describe schema change"
uv run alembic upgrade head
```

The repository flushes changes into the caller's transaction and does not
commit it. This keeps transaction boundaries with the application service or
unit of work. The database models use PostgreSQL UUID, JSONB, and native enum
types. Relationships use explicit loading to avoid implicit I/O in async code.

## Quality checks

```bash
uv run ruff check .
uv run mypy app
uv run pytest
```

## Project layout

```text
app/
  api/          HTTP routes and dependency wiring
  core/         Settings and cross-cutting configuration
  db/           Async engine, session factory, and ORM base
  models/       SQLAlchemy models
  repositories/ Persistence access layer
  schemas/      API request and response schemas
  services/     Application services
  utils/        Shared utilities
  workers/      Background worker entry points
alembic/        Database migration environment and revisions
tests/          Automated tests
```
