import asyncio
import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, Response
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .config import Settings
from .observability.logging import configure_logging
from .observability.metrics import METRICS

configure_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env()
    app.state.settings = settings
    app.state.db = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=10)
    app.state.redis = Redis.from_url(settings.redis_url, decode_responses=True)
    app.state.worker_task = None
    app.state.shutdown = asyncio.Event()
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
        await app.state.redis.aclose()
        await app.state.db.close()


app = FastAPI(title="PulseSync", version="0.1.0", lifespan=lifespan)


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
