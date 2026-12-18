# PulseSync

PulseSync is a resilient SaaS webhook and API ingestion service built with Python, FastAPI, `asyncio`, PostgreSQL, Redis, and Docker. It accepts signed webhook deliveries, polls paginated REST APIs, normalizes provider-specific records, and durably processes them with idempotency, worker leases, retries, rate limits, a circuit breaker, and dead-letter replay.

PulseSync is useful as a foundation for SaaS integrations that require:

- Durable webhook and API ingestion
- Idempotent processing and duplicate detection
- Incremental polling with persisted cursors
- Retry, backoff, rate-limit, and circuit-breaker controls
- Dead-letter queue inspection and replay
- Health, readiness, and metrics endpoints
- PostgreSQL-backed exactly-once effective state transitions

## Current project status

The repository includes versioned plain-SQL migrations, direct asynchronous PostgreSQL repositories, signed webhook ingress, paginated REST synchronization, a durable job worker, retry/backoff, Redis rate limiting with a PostgreSQL fallback, a PostgreSQL-coordinated circuit breaker, dead-letter replay, token-protected operations endpoints, and Docker-based verification. Sync runs are started on demand through the operations API; a periodic scheduler and a live event-stream transport are not included yet.

## Technology

- Python 3.12+
- FastAPI and Uvicorn
- `asyncio`
- PostgreSQL
- Redis
- Docker and Docker Compose
- Direct asynchronous PostgreSQL access through `asyncpg`
- Plain SQL migrations

## Prerequisites

Choose one setup:

- Docker Desktop or Docker Engine, plus Docker Compose
- For local Python execution: Python 3.12, PostgreSQL, and Redis

## Installation

### 1. Clone the repository

```powershell
git clone https://github.com/MatrixAwakens69/pulse-sync.git
cd pulse-sync
```

### 2. Create a project virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

On PowerShell, activation may require:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
```

`.venv/` is local to this project and is excluded from Git.

### 3. Configure environment variables

Start with the provided example:

```powershell
Copy-Item .env.example .env
```

Update `.env` or export the variables in your shell. Required settings include:

| Variable | Description |
|---|---|
| `DATABASE_URL` | PostgreSQL connection URL |
| `REDIS_URL` | Redis connection URL |
| `WEBHOOK_SECRET` | Secret used to verify webhook signatures |
| `OPERATIONS_TOKEN` | Token required in the `X-Operations-Token` header for administrative endpoints |

Optional settings include payload limits, lease durations, attempt limits, HTTP timeouts, and shutdown timeout. See `.env.example` for local-only defaults. Copy it to `.env` and replace both local tokens before using the service outside a private development machine; Compose loads `.env` as an override when present.

Never commit real secrets or `.env` files.

## Running locally with Docker

Build and start PostgreSQL, Redis, the mock upstream, and the application:

```powershell
docker compose up --build
```

The API is available at:

- <http://localhost:8001>
- Interactive API documentation: <http://localhost:8001/docs>
- OpenAPI JSON: <http://localhost:8001/openapi.json>

Stop the services:

```powershell
docker compose down
```

Remove the PostgreSQL volume for a clean local database:

```powershell
docker compose down -v
```

## Running the application without Docker

Start PostgreSQL and Redis locally, configure `.env`, then run:

```powershell
.\.venv\Scripts\Activate.ps1
python -m uvicorn pulsesync.main:app --host 127.0.0.1 --port 8000 --reload
```

The process loads required environment variables at startup and fails fast when required configuration is missing.

## Available endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/healthz` | Basic process health |
| `GET` | `/readyz` | PostgreSQL and Redis readiness |
| `GET` | `/metrics` | Prometheus-compatible text metrics |
| `POST` | `/webhooks/{provider}` | Verify HMAC, deduplicate a delivery, and durably enqueue a job |
| `GET` | `/operations/connectors` | List configured connectors; requires `X-Operations-Token` |
| `POST` | `/operations/connectors` | Create or update a connector; requires `X-Operations-Token` |
| `GET` | `/operations/connectors/{key}` | Connector health and cursor status; requires `X-Operations-Token` |
| `POST` | `/operations/connectors/{key}/sync?scope=default` | Trigger a paginated REST sync; requires `X-Operations-Token` |
| `GET` | `/operations/sync-runs` | Paginated sync-run history; requires `X-Operations-Token` |
| `GET` | `/operations/sync-runs/{run_id}` | Inspect one sync run; requires `X-Operations-Token` |
| `GET` | `/operations/dlq?status=OPEN` | Inspect dead-letter entries without returning payloads; requires `X-Operations-Token` |
| `POST` | `/operations/dlq/{dlq_id}/replay` | Queue a replay of an open dead-letter job; requires `X-Operations-Token` |
| `GET` | `/docs` | Interactive FastAPI documentation |

### Try the mock REST connector

The mock upstream is reachable by the application container at `http://mock-upstream:9000`. In PowerShell, use the local development token from `.env.example` (or your own `.env` value):

```powershell
$headers = @{ "X-Operations-Token" = "change-me-local-only" }
$body = @{
	connector_key = "demo"
	kind = "REST_POLL"
	enabled = $true
	config = @{ base_url = "http://mock-upstream:9000"; page_size = 2 }
} | ConvertTo-Json -Depth 10
Invoke-RestMethod -Method Post -Uri "http://localhost:8001/operations/connectors" `
	-Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod -Method Post `
	-Uri "http://localhost:8001/operations/connectors/demo/sync?scope=sample" `
	-Headers $headers
Invoke-RestMethod -Uri "http://localhost:8001/operations/connectors/demo" -Headers $headers
```

The mock service contains five records. A successful sync checkpoints pages in PostgreSQL and queues the records; the background worker normalizes them into event history and current entity state. Connector configuration responses redact fields whose names contain `token`, `secret`, or `password`.

## Testing

Run the standard-library test suite. PostgreSQL-backed cases use the local Compose database and skip when it is unavailable:

```powershell
.\.venv\Scripts\Activate.ps1
python -m unittest discover -s tests -v
```

Run lint checks:

```powershell
python -m ruff check src tests
python -m ruff format --check src tests
```

Run static typing when the implementation has been configured for the complete codebase:

```powershell
python -m mypy src
```

## Development workflow

Implementation follows the step-by-step plan in `PLAN.md`. Each step should:

1. Implement one cohesive feature area.
2. Add or update unit and integration tests.
3. Run lint, formatting, typing, and applicable tests.
4. Fix all failures.
5. Commit and verify a clean Git working tree before continuing.

## Security notes

- Keep `WEBHOOK_SECRET`, `OPERATIONS_TOKEN`, and database credentials out of source control.
- The example secrets are for local testing only; set unique high-entropy values before exposing the service.
- Configure payload-size limits before accepting external traffic.
- Verify webhook signatures before durable processing.
- Redact provider secrets and tokens from logs and operational responses.
- Add TLS, external secret management, and database/Redis network restrictions before production deployment.
- Operations endpoints are disabled when `OPERATIONS_TOKEN` is unset. Protect the token as an administrative credential.

## Current boundaries

- REST connector runs are manually triggered and complete within the initiating HTTP request; there is no periodic scheduler yet.
- `EVENT_STREAM` is an accepted source kind for webhook-style event payloads, not a long-lived SSE/WebSocket client.
- Redis is used for shared rate-limit buckets; if unavailable, the limiter uses PostgreSQL. Circuit-breaker state and worker leases are PostgreSQL-coordinated.
- The outbox table is present in the schema, but a separate outbox delivery worker is not implemented.
- Production deployment still needs provider-specific authentication setup, TLS, secret rotation, retention policies, and operational alerting.

## Repository layout

```text
pulse-sync/
├── PLAN.md
├── README.md
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── .env.example
├── migrations/
├── src/pulsesync/
│   ├── api/
│   ├── connectors/
│   ├── domain/
│   ├── normalization/
│   ├── observability/
│   ├── persistence/
│   ├── resilience/
│   └── workers/
└── tests/
```

## License

License terms have not yet been added. Add a license before public distribution or reuse.
