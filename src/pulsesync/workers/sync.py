import asyncio
import logging
import os
import socket
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import asyncpg
from redis.asyncio import Redis

from ..connectors.base import Connector, ConnectorError, ConnectorHTTPError, ConnectorPage
from ..domain.models import UnifiedEvent
from ..normalization.mappers import NormalizationError, canonical_digest, normalize_rest_record
from ..observability.metrics import METRICS
from ..persistence.repositories import CursorRepository, SyncRunRepository
from ..resilience.backoff import exponential_backoff, parse_retry_after
from ..resilience.circuit_breaker import CircuitBreaker, CircuitOpenError
from ..resilience.rate_limiter import DistributedRateLimiter

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SyncResult:
    run_id: str
    connector_key: str
    scope: str
    pages_processed: int
    jobs_enqueued: int
    cursor: str | None


class SyncRunner:
    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        max_attempts: int,
        lease_seconds: int,
        max_pages: int = 1000,
        redis: Redis | None = None,
        max_fetch_attempts: int = 4,
    ) -> None:
        if max_pages < 1 or max_fetch_attempts < 1:
            raise ValueError("max_pages and max_fetch_attempts must be at least one")
        self.pool = pool
        self.max_attempts = max_attempts
        self.lease_seconds = lease_seconds
        self.max_pages = max_pages
        self.max_fetch_attempts = max_fetch_attempts
        self.cursors = CursorRepository(pool)
        self.runs = SyncRunRepository(pool)
        self.rate_limiter = DistributedRateLimiter(
            capacity=10, refill_per_second=1, redis=redis, pool=pool
        )
        self.circuit_breaker = CircuitBreaker(pool)

    async def run(self, connector: Connector, scope: str = "default") -> SyncResult:
        owner = f"{socket.gethostname()}:{os.getpid()}:{uuid4()}"
        run_id = await self.runs.begin(connector.key, scope, owner, self.lease_seconds)
        pages_processed = 0
        jobs_enqueued = 0
        heartbeat_stop = asyncio.Event()
        heartbeat_task = asyncio.create_task(
            self._heartbeat(run_id, owner, heartbeat_stop), name=f"sync-lease-{run_id}"
        )
        try:
            cursor, version = await self.cursors.get(connector.key, scope)
            if cursor is not None and not isinstance(cursor, str):
                raise ValueError("persisted REST cursor is not a string")
            seen_cursors: set[str] = {cursor} if cursor is not None else set()

            for _ in range(self.max_pages):
                page = await self._fetch_page(connector, cursor, owner)
                records: list[tuple[str, dict[str, Any]]] = []
                for raw_record in page.items:
                    try:
                        event: UnifiedEvent = normalize_rest_record(connector.key, raw_record)
                        idempotency_key = event.idempotency_key
                    except NormalizationError:
                        idempotency_key = f"digest:{connector.key}:{canonical_digest(raw_record)}"
                    records.append((idempotency_key, raw_record))

                if page.next_cursor is not None and page.next_cursor in seen_cursors:
                    raise ValueError("upstream repeated a pagination cursor")
                checkpoint = page.next_cursor
                if checkpoint is None:
                    checkpoint = page.resume_cursor if page.resume_cursor is not None else cursor
                version, new_jobs = await self.runs.commit_page(
                    run_id=run_id,
                    owner=owner,
                    connector_key=connector.key,
                    scope=scope,
                    records=tuple(records),
                    next_cursor=checkpoint,
                    expected_cursor_version=version,
                    max_attempts=self.max_attempts,
                    lease_seconds=self.lease_seconds,
                )
                pages_processed += 1
                jobs_enqueued += new_jobs
                METRICS.increment("sync_pages_committed_total")
                METRICS.increment("sync_jobs_enqueued_total", new_jobs)
                if page.next_cursor is None:
                    cursor = checkpoint
                    break
                cursor = page.next_cursor
                seen_cursors.add(cursor)
            else:
                raise ValueError(f"sync exceeded the maximum page count ({self.max_pages})")

            await self.runs.finish(run_id, owner)
            METRICS.increment("sync_runs_succeeded_total")
            return SyncResult(run_id, connector.key, scope, pages_processed, jobs_enqueued, cursor)
        except asyncio.CancelledError:
            try:
                await self.runs.fail(
                    run_id, owner, "SYNC_CANCELLED", "sync interrupted during shutdown"
                )
            except Exception:
                logger.exception("failed to persist cancelled sync state", extra={"run_id": run_id})
            raise
        except Exception as error:
            failure_code = str(getattr(error, "failure_code", "SYNC_FAILED"))
            safe_message = str(error) if getattr(error, "failure_code", None) else "sync failed"
            try:
                await self.runs.fail(run_id, owner, failure_code, safe_message)
            except Exception:
                logger.exception("failed to persist sync failure state", extra={"run_id": run_id})
            METRICS.increment("sync_runs_failed_total")
            raise
        finally:
            heartbeat_stop.set()
            await heartbeat_task

    async def _heartbeat(self, run_id: str, owner: str, stop: asyncio.Event) -> None:
        interval = max(0.1, self.lease_seconds / 3)
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
                return
            except TimeoutError:
                try:
                    renewed = await self.runs.renew(run_id, owner, self.lease_seconds)
                except Exception:
                    logger.exception("sync lease heartbeat failed", extra={"run_id": run_id})
                    continue
                if not renewed:
                    logger.error("sync lease was lost", extra={"run_id": run_id})
                    return

    async def _fetch_page(
        self, connector: Connector, cursor: str | None, owner: str
    ) -> ConnectorPage:
        for attempt in range(1, self.max_fetch_attempts + 1):
            permit = await self.circuit_breaker.acquire_permit(connector.key, owner)
            if not permit.allowed:
                if attempt == self.max_fetch_attempts:
                    raise CircuitOpenError(permit.wait_seconds)
                await asyncio.sleep(permit.wait_seconds)
                continue
            await self.rate_limiter.acquire(connector.key)
            try:
                page = await connector.fetch_page(cursor)
            except ConnectorError as error:
                await self.circuit_breaker.record_failure(connector.key, error.failure_code)
                if not error.retryable or attempt == self.max_fetch_attempts:
                    raise
                if isinstance(error, ConnectorHTTPError) and error.status_code == 429:
                    delay = parse_retry_after(error.retry_after)
                    if delay is not None:
                        await self.rate_limiter.defer(connector.key, min(delay, 300.0))
                        continue
                await asyncio.sleep(exponential_backoff(attempt))
            else:
                await self.circuit_breaker.record_success(connector.key)
                return page
        raise RuntimeError("upstream fetch retry loop ended unexpectedly")
