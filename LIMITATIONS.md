# Known Limitations

- **External side effects can repeat.** A process can die after a handler sends
  an email or calls another service but before success is committed. Consumers
  should use idempotency keys or an outbox at the integration boundary.
- **A slow or blocked handler can be reclaimed.** If it does not refresh its
  heartbeat within `WORKER_TIMEOUT_SECONDS`, another worker may execute the job
  while the original side effect is still in flight. Set heartbeat and timeout
  values for the longest expected pause and make handlers safe to repeat.
- **Worker shutdown is graceful only when the process can handle SIGTERM/SIGINT.**
  SIGKILL, machine loss, and container runtime failure are handled by lease
  expiration, after the configured timeout.
- **Retry backoff is uncapped and has no jitter.** Large retry counts can
  produce long waits and synchronized retry bursts. A maximum delay and jitter
  may be needed for large deployments.
- **Operational statistics query live tables.** Attempt latency and retry
  aggregates grow more expensive as history accumulates. No retention or
  pre-aggregated metrics store is implemented.
- **Worker heartbeats are retained indefinitely.** Old heartbeat rows are
  ignored after timeout but not pruned.
- **The built-in worker has no job handlers.** Production deployments must
  configure `WORKER_HANDLER_MODULE` to a module that registers their handlers;
  otherwise the worker exits at startup and Compose restarts it.
- **There is no authentication, tenant isolation, rate limiting, or per-tenant
  quota enforcement.** `GET /jobs/{id}` can expose a persisted handler error;
  place the API behind an appropriate trusted boundary and keep secrets out of
  handler exception messages.
- **Compose's database credentials are development defaults.** Production
  deployments must supply secrets from a managed secret store and restrict
  PostgreSQL network access.
- **Soak testing is opt-in.** The 2,000-job randomized shutdown test requires a
  dedicated PostgreSQL test database and `RUN_SOAK_TESTS=1`; it is not part of
  the default CI run.
- **Chaos coverage kills a worker subprocess on the same host.** It validates
  PostgreSQL lease recovery after process termination, but does not emulate host
  loss, kernel failure, or storage/network partitions.
