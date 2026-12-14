# PulseSync Implementation Plan

## Technology constraint

- Python 3.12
- FastAPI
- asyncio
- PostgreSQL
- Redis
- Docker / Docker Compose
- No ORM or migration framework. PostgreSQL access uses an async driver and versioned plain-SQL migrations.

## Architecture

- `api/`: webhook ingress and operational endpoints
- `connectors/`: paginated REST and event-stream connector protocols and implementations
- `normalization/`: typed canonical event mapping
- `domain/`: state enums and transition validation
- `persistence/`: PostgreSQL repositories and transactions
- `workers/`: scheduler, leases, retries, replay, and graceful shutdown
- `resilience/`: rate limiting, retry/backoff, and circuit breaking
- `observability/`: JSON logs and text metrics
- `mock_upstream/`: offline test fixture service

## Persistence

- PostgreSQL is authoritative for receipts, jobs, events, cursors, runs, DLQ, outbox, and connector health.
- Redis accelerates shared coordination; PostgreSQL remains a correctness fallback.
- Unique constraints and `INSERT ... ON CONFLICT` provide exactly-once effective state.
- Every page and event mutation is transactional with cursor advancement.

## Step policy

1. Implement one cohesive step.
2. Run applicable unit, integration, and feature verification.
3. Fix all failures.
4. Commit the passing state.
5. Report the commit and test results before proceeding.

## Implementation steps

1. Repository bootstrap: configuration, typed models, JSON logging, application lifecycle, migration runner, Docker and README skeleton.
2. PostgreSQL schema and repository primitives.
3. Webhook ingress, HMAC verification, durable receipt/job insertion, and duplicate detection.
4. REST/event-stream connectors, canonical normalization, and paginated sync cursor commits.
5. Worker leases, retry/backoff, Redis/PostgreSQL limiting, circuit breaker, stale recovery, and DLQ replay.
6. Operational APIs, health/readiness, metrics, connector status, sync triggers, and DLQ inspection.
7. Docker Compose, mock upstream, end-to-end fixtures, and comprehensive tests.
8. Full verification, documentation, and final commit.

## Local environment policy

- Each project has an isolated `.venv` virtual environment.
- `.venv/` is excluded from Git.
- Dependencies are installed into `.venv` before running tests or the application.
