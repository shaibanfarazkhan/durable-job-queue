# Durable Job Queue Design

## Verified assumptions

- PostgreSQL is the source of truth for job state, attempts, dead letters, and
  worker liveness. Queue claims use row locks with `FOR UPDATE SKIP LOCKED`.
- Claiming and the `PENDING`/`RETRY` to `RUNNING` transition happen in one
  transaction. Handler work runs after that transaction commits.
- Execution is **at least once**. A worker can complete an external side effect
  and die before recording success, so handlers must make external effects
  idempotent where possible.
- A worker process heartbeat reports process liveness. A job heartbeat reports
  the lease for one running job. The recovery service treats a missing or
  expired job heartbeat as a failed attempt and requeues it, or dead-letters it
  once the configured attempt limit is reached.
- The current retry delay is exponential without jitter or a maximum delay.
- `GET /stats` is a live aggregate. Queue latency is creation to first attempt
  start; processing latency is the average duration of completed attempts.
  Retry count is the number of unsuccessful attempt records, including final
  failures. Active workers have a heartbeat inside the configured timeout.
- `pending_jobs` includes `PENDING` and `RETRY`; `queue_depth` includes scheduled
  and currently due queued jobs.
- API errors use a stable envelope with safe validation locations and a
  generated request ID. JSON logs include the same request ID for correlation.
- The worker refuses to start without a handler module that registers at least
  one handler. This prevents consuming jobs with an empty handler registry.

## Open questions

- Should the service guarantee at-least-once execution only, or should callers
  be offered stronger exactly-once-like patterns through idempotency helpers?
- What retention period should apply to completed jobs, attempts, and dead
  letters, and what archival mechanism is required?
- Should job handlers receive a versioned schema or handler version so old jobs
  remain executable after deployments?
- Should `/stats` remain a live aggregate at higher volume, or should the
  deployment require a periodic rollup/read model?
- What authentication, authorization, tenant isolation, and per-tenant quotas
  are required before exposing the service beyond a trusted network?
- Should retry policy support per-job overrides, jitter, and a hard maximum
  delay?

## Rejected alternatives

- **An in-memory queue as the source of truth:** it loses accepted jobs when a
  process restarts and cannot coordinate multiple workers.
- **A process-local lock around job claiming:** it cannot coordinate separate
  containers or hosts. PostgreSQL row locks coordinate all worker processes.
- **Running workers inside API request processes:** API scaling and worker
  lifecycle would become coupled, and web process restarts would interrupt work.
- **Holding a database transaction open while a handler executes:** long
  transactions retain locks and connections during arbitrary external I/O.
- **Exactly-once execution claims:** PostgreSQL cannot atomically commit with
  arbitrary partner side effects; idempotent handlers and at-least-once
  delivery are the practical contract.
- **Adding a broker before queue measurements require it:** it duplicates
  delivery state and recovery responsibilities while PostgreSQL already
  provides durable rows and concurrent claims for the current scope.
