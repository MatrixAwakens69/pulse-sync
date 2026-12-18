import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import asyncpg
from fastapi import FastAPI, Request, Response
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .api.operations import router as operations_router
from .api.webhooks import router as webhook_router
from .config import Settings
from .observability.logging import configure_logging
from .observability.metrics import METRICS
from .persistence.migrations import MigrationRunner
from .persistence.repositories import JobRepository, WebhookRepository
from .workers.jobs import JobWorker

configure_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings.from_env()
    app.state.settings = settings
    app.state.db = await asyncpg.create_pool(
        settings.database_url,
        min_size=1,
        max_size=10,
        timeout=settings.connect_timeout_seconds,
        command_timeout=settings.total_timeout_seconds,
    )
    app.state.redis = Redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=settings.connect_timeout_seconds,
        socket_timeout=settings.total_timeout_seconds,
    )
    migrations = await MigrationRunner.from_project_root().apply(app.state.db)
    if migrations:
        logger.info("database migrations applied", extra={"migration_versions": migrations})
    app.state.job_repository = JobRepository(app.state.db)
    app.state.webhook_repository = WebhookRepository(app.state.db, app.state.job_repository)
    app.state.shutdown = asyncio.Event()
    worker = JobWorker(
        app.state.db,
        claim_size=settings.job_claims,
        lease_seconds=settings.job_lease_seconds,
    )
    app.state.worker_task = asyncio.create_task(worker.run(app.state.shutdown))
    try:
        yield
    finally:
        app.state.shutdown.set()
        task = app.state.worker_task
        if task:
            try:
                await asyncio.wait_for(task, timeout=settings.shutdown_timeout_seconds)
            except TimeoutError:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        await app.state.redis.aclose()
        await app.state.db.close()


app = FastAPI(title="PulseSync", version="0.1.0", lifespan=lifespan)
app.include_router(webhook_router)
app.include_router(operations_router)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: Request) -> Response:
    try:
        await request.app.state.db.fetchval("SELECT 1")
        await request.app.state.redis.ping()
        return Response(content='{"status":"ready"}', media_type="application/json")
    except (asyncpg.PostgresError, RedisError, AttributeError):
        return Response(
            status_code=503, content='{"status":"not_ready"}', media_type="application/json"
        )


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=METRICS.render(), media_type="text/plain; version=0.0.4")
