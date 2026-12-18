import logging
import os
import socket
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import asyncpg

from ..connectors.base import Connector
from ..domain.models import UnifiedEvent
from ..normalization.mappers import NormalizationError, canonical_digest, normalize_rest_record
from ..observability.metrics import METRICS
from ..persistence.repositories import CursorRepository, SyncRunRepository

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
    ) -> None:
        if max_pages < 1:
            raise ValueError("max_pages must be at least one")
        self.pool = pool
        self.max_attempts = max_attempts
        self.lease_seconds = lease_seconds
        self.max_pages = max_pages
        self.cursors = CursorRepository(pool)
        self.runs = SyncRunRepository(pool)

    async def run(self, connector: Connector, scope: str = "default") -> SyncResult:
        owner = f"{socket.gethostname()}:{os.getpid()}:{uuid4()}"
        run_id = await self.runs.begin(connector.key, scope, owner, self.lease_seconds)
        pages_processed = 0
        jobs_enqueued = 0
        try:
            cursor, version = await self.cursors.get(connector.key, scope)
            if cursor is not None and not isinstance(cursor, str):
                raise ValueError("persisted REST cursor is not a string")
            seen_cursors: set[str] = {cursor} if cursor is not None else set()

            for _ in range(self.max_pages):
                page = await connector.fetch_page(cursor)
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
        except Exception as error:
            failure_code = str(getattr(error, "failure_code", "SYNC_FAILED"))
            safe_message = str(error) if getattr(error, "failure_code", None) else "sync failed"
            try:
                await self.runs.fail(run_id, owner, failure_code, safe_message)
            except Exception:
                logger.exception("failed to persist sync failure state", extra={"run_id": run_id})
            METRICS.increment("sync_runs_failed_total")
            raise
