# PulseSync

PulseSync is a resilient multi-source SaaS webhook and API ingestion engine being built with Python, FastAPI, `asyncio`, PostgreSQL, Redis, and Docker. It is designed to receive webhook deliveries, poll external APIs, normalize provider-specific payloads, and persist canonical event state safely under retries, duplicate deliveries, and worker restarts.

PulseSync is useful as a foundation for SaaS integrations that require:

- Durable webhook and API ingestion
- Idempotent processing and duplicate detection
- Incremental polling with persisted cursors
- Retry, backoff, rate-limit, and circuit-breaker controls
- Dead-letter queue inspection and replay
- Health, readiness, and metrics endpoints
- PostgreSQL-backed exactly-once effective state transitions

## Current project status

The repository currently includes the application bootstrap, typed environment configuration, JSON logging, Prometheus-compatible text metrics, health/readiness/metrics endpoints, Docker services, and the implementation plan. PostgreSQL migrations, webhook ingestion, connectors, workers, and DLQ processing are implemented incrementally in subsequent development steps.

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

Optional settings include payload limits, lease durations, attempt limits, HTTP timeouts, and shutdown timeout. See `.env.example` for defaults.

Never commit real secrets or `.env` files.

## Running locally with Docker

Build and start PostgreSQL, Redis, and the application:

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
| `GET` | `/docs` | Interactive FastAPI documentation |

## Testing

Run the standard-library test suite:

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

- Keep `WEBHOOK_SECRET` and database credentials out of source control.
- Configure payload-size limits before accepting external traffic.
- Verify webhook signatures before durable processing.
- Redact provider secrets and tokens from logs and operational responses.
- Add TLS, external secret management, and database/Redis network restrictions before production deployment.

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
