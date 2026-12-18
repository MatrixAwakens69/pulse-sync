import hmac
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast
from uuid import UUID, uuid4

import asyncpg

from ..domain.models import EnqueuedJob, UnifiedEvent


@dataclass(frozen=True, slots=True)
class WebhookAcceptance:
    receipt_id: str
    job: EnqueuedJob | None
    duplicate: bool


class WebhookPayloadConflict(ValueError):
    """A delivery identifier was reused with a different payload digest."""


class SyncAlreadyRunning(RuntimeError):
    """A sync lease already exists for the connector and scope."""


@dataclass(frozen=True, slots=True)
class SyncRun:
    id: str
    connector_key: str
    scope: str
    status: str
    pages_processed: int
    requested_at: datetime


class SyncRunRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def begin(self, connector_key: str, scope: str, owner: str, lease_seconds: int) -> str:
        run_id = uuid4()
        try:
            async with self.pool.acquire() as connection, connection.transaction():
                await connection.execute(
                    """INSERT INTO sync_runs(id, connector_key, scope, status)
                    VALUES($1, $2, $3, 'REQUESTED')""",
                    run_id,
                    connector_key,
                    scope,
                )
                claimed = await connection.fetchval(
                    """UPDATE sync_runs SET status = 'CLAIMED', lease_owner = $2,
                        lease_until = now() + ($3 * interval '1 second'), started_at = now()
                    WHERE id = $1 AND status = 'REQUESTED' RETURNING id""",
                    run_id,
                    owner,
                    lease_seconds,
                )
                if claimed is None:
                    raise RuntimeError("new sync run could not be claimed")
                await connection.execute(
                    "UPDATE sync_runs SET status = 'RUNNING' WHERE id = $1 AND status = 'CLAIMED'",
                    run_id,
                )
        except asyncpg.UniqueViolationError as error:
            raise SyncAlreadyRunning("a sync is already active for this connector scope") from error
        return str(run_id)

    async def commit_page(
        self,
        *,
        run_id: str,
        owner: str,
        connector_key: str,
        scope: str,
        records: tuple[tuple[str, dict[str, Any]], ...],
        next_cursor: str | None,
        expected_cursor_version: int,
        max_attempts: int,
        lease_seconds: int,
    ) -> tuple[int, int]:
        """Atomically enqueue a fetched page, checkpoint its cursor, and extend its lease."""
        new_jobs = 0
        async with self.pool.acquire() as connection, connection.transaction():
            for idempotency_key, payload in records:
                inserted = await connection.fetchval(
                    """INSERT INTO ingestion_jobs(
                        id, idempotency_key, provider, source_kind, raw_payload,
                        status, max_attempts
                    ) VALUES($1, $2, $3, 'REST_POLL', $4::jsonb, 'RECEIVED', $5)
                    ON CONFLICT(idempotency_key) DO NOTHING RETURNING id""",
                    uuid4(),
                    idempotency_key,
                    connector_key,
                    _json(payload),
                    max_attempts,
                )
                if inserted is not None:
                    new_jobs += 1
            cursor_row = await connection.fetchrow(
                """INSERT INTO sync_cursors(connector_key, scope, cursor, version)
                SELECT $1, $2, $3::jsonb, 1
                WHERE $4 = 0 OR EXISTS (
                    SELECT 1 FROM sync_cursors WHERE connector_key = $1 AND scope = $2
                )
                ON CONFLICT(connector_key, scope) DO UPDATE SET
                  cursor = EXCLUDED.cursor,
                  version = sync_cursors.version + 1,
                  updated_at = now()
                WHERE sync_cursors.version = $4
                RETURNING version""",
                connector_key,
                scope,
                _json(next_cursor) if next_cursor is not None else "null",
                expected_cursor_version,
            )
            if cursor_row is None:
                raise RuntimeError("cursor compare-and-set conflict during page commit")
            run_row = await connection.fetchrow(
                """UPDATE sync_runs SET pages_processed = pages_processed + 1,
                    cursor_after = $4::jsonb,
                    lease_until = now() + ($3 * interval '1 second')
                WHERE id = $1 AND status = 'RUNNING' AND lease_owner = $2
                RETURNING pages_processed""",
                UUID(run_id),
                owner,
                lease_seconds,
                _json(next_cursor) if next_cursor is not None else "null",
            )
            if run_row is None:
                raise RuntimeError("sync run lease was lost before page commit")
            return int(cursor_row["version"]), new_jobs

    async def finish(self, run_id: str, owner: str) -> None:
        async with self.pool.acquire() as connection:
            row = await connection.fetchval(
                """UPDATE sync_runs SET status = 'SUCCEEDED', completed_at = now(),
                    lease_owner = NULL, lease_until = NULL
                WHERE id = $1 AND status = 'RUNNING' AND lease_owner = $2 RETURNING id""",
                UUID(run_id),
                owner,
            )
        if row is None:
            raise RuntimeError("sync run could not be marked successful because its lease was lost")

    async def fail(self, run_id: str, owner: str, code: str, message: str) -> None:
        async with self.pool.acquire() as connection:
            await connection.execute(
                """UPDATE sync_runs SET status = 'FAILED_RETRYABLE', failure_code = $3,
                    failure_message = $4, completed_at = now(), lease_owner = NULL, lease_until = NULL
                WHERE id = $1 AND status IN ('RUNNING', 'CLAIMED') AND lease_owner = $2""",
                UUID(run_id),
                owner,
                code[:128],
                message[:1000],
            )


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


class ConnectorRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def upsert(
        self, connector_key: str, kind: str, config: dict[str, Any], enabled: bool = True
    ) -> None:
        if kind not in {"REST_POLL", "EVENT_STREAM"}:
            raise ValueError(f"unsupported connector kind: {kind}")
        async with self.pool.acquire() as connection, connection.transaction():
            await connection.execute(
                """INSERT INTO connectors(connector_key, kind, config, enabled)
                    VALUES($1, $2, $3::jsonb, $4)
                    ON CONFLICT(connector_key) DO UPDATE SET
                      kind = EXCLUDED.kind, config = EXCLUDED.config,
                      enabled = EXCLUDED.enabled, updated_at = now()""",
                connector_key,
                kind,
                _json(config),
                enabled,
            )
            await connection.execute(
                "INSERT INTO connector_health(connector_key) VALUES($1) ON CONFLICT DO NOTHING",
                connector_key,
            )

    async def list(self) -> list[asyncpg.Record]:
        async with self.pool.acquire() as connection:
            rows = await connection.fetch(
                "SELECT connector_key, kind, enabled, config, created_at, updated_at FROM connectors "
                "ORDER BY connector_key"
            )
            return cast(list[asyncpg.Record], rows)


class JobRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def enqueue(
        self,
        *,
        idempotency_key: str,
        provider: str,
        source_kind: str,
        payload: dict[str, Any],
        max_attempts: int,
        receipt_id: str | None = None,
        replay_of: str | None = None,
    ) -> tuple[EnqueuedJob, bool]:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        if source_kind not in {"WEBHOOK", "REST_POLL", "EVENT_STREAM"}:
            raise ValueError(f"unsupported source kind: {source_kind}")
        async with self.pool.acquire() as connection:  # noqa: SIM117
            async with connection.transaction():
                row = await connection.fetchrow(
                    """INSERT INTO ingestion_jobs(
                        id, idempotency_key, provider, source_kind, receipt_id, raw_payload,
                        status, max_attempts, replay_of
                    ) VALUES($1, $2, $3, $4, $5, $6::jsonb, 'RECEIVED', $7, $8)
                    ON CONFLICT(idempotency_key) DO NOTHING
                    RETURNING id, idempotency_key, provider, source_kind, status, attempts, created_at""",
                    uuid4(),
                    idempotency_key,
                    provider,
                    source_kind,
                    UUID(receipt_id) if receipt_id else None,
                    _json(payload),
                    max_attempts,
                    UUID(replay_of) if replay_of else None,
                )
                inserted = row is not None
                if row is None:
                    row = await connection.fetchrow(
                        """SELECT id, idempotency_key, provider, source_kind, status, attempts, created_at
                        FROM ingestion_jobs WHERE idempotency_key = $1""",
                        idempotency_key,
                    )
                if row is None:
                    raise RuntimeError("job idempotency conflict resolved without a row")
                return _job_from_row(row), inserted

    async def get(self, job_id: str) -> asyncpg.Record | None:
        async with self.pool.acquire() as connection:
            return await connection.fetchrow(
                "SELECT * FROM ingestion_jobs WHERE id = $1", UUID(job_id)
            )


class WebhookRepository:
    def __init__(self, pool: asyncpg.Pool, jobs: JobRepository) -> None:
        self.pool = pool
        self.jobs = jobs

    async def accept(
        self,
        *,
        provider: str,
        delivery_id: str,
        payload_sha256: str,
        raw_payload: dict[str, Any],
        safe_headers: dict[str, str],
        max_attempts: int,
    ) -> WebhookAcceptance:
        receipt_id = uuid4()
        job_id = uuid4()
        idempotency_key = f"webhook:{provider}:{delivery_id}"
        async with self.pool.acquire() as connection:  # noqa: SIM117
            async with connection.transaction():
                receipt = await connection.fetchrow(
                    """INSERT INTO webhook_receipts(
                        id, provider, delivery_id, payload_sha256, raw_payload, safe_headers,
                        signature_valid, status
                    ) VALUES($1, $2, $3, $4, $5::jsonb, $6::jsonb, TRUE, 'ACCEPTED')
                    ON CONFLICT(provider, delivery_id) DO NOTHING
                    RETURNING id""",
                    receipt_id,
                    provider,
                    delivery_id,
                    payload_sha256,
                    _json(raw_payload),
                    _json(safe_headers),
                )
                if receipt is None:
                    existing = await connection.fetchrow(
                        "SELECT id, payload_sha256 FROM webhook_receipts "
                        "WHERE provider = $1 AND delivery_id = $2",
                        provider,
                        delivery_id,
                    )
                    if existing is None:
                        raise RuntimeError("duplicate receipt conflict resolved without a row")
                    if not hmac.compare_digest(str(existing["payload_sha256"]), payload_sha256):
                        raise WebhookPayloadConflict(
                            "delivery identifier was reused with a different payload"
                        )
                    return WebhookAcceptance(str(existing["id"]), None, True)
                job = await connection.fetchrow(
                    """INSERT INTO ingestion_jobs(
                        id, idempotency_key, provider, source_kind, receipt_id, raw_payload,
                        status, max_attempts
                    ) VALUES($1, $2, $3, 'WEBHOOK', $4, $5::jsonb, 'RECEIVED', $6)
                    ON CONFLICT(idempotency_key) DO NOTHING
                    RETURNING id, idempotency_key, provider, source_kind, status, attempts, created_at""",
                    job_id,
                    idempotency_key,
                    provider,
                    receipt_id,
                    _json(raw_payload),
                    max_attempts,
                )
                if job is None:
                    existing = await connection.fetchrow(
                        """SELECT id, idempotency_key, provider, source_kind, status, attempts, created_at
                        FROM ingestion_jobs WHERE idempotency_key = $1""",
                        idempotency_key,
                    )
                    if existing is None:
                        raise RuntimeError("job idempotency conflict resolved without a row")
                    job = existing
                await connection.execute(
                    "UPDATE webhook_receipts SET status = 'ACCEPTED' WHERE id = $1", receipt_id
                )
                return WebhookAcceptance(str(receipt_id), _job_from_row(job), False)


class EventRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def persist(self, event: UnifiedEvent) -> bool:
        """Persist event history and update current entity state in one transaction.

        Returns False if this exact provider/idempotency-key pair was already persisted.
        A stale event is recorded in history but cannot replace newer entity state.
        """
        async with self.pool.acquire() as connection:  # noqa: SIM117
            async with connection.transaction():
                event_id = uuid4()
                inserted = await connection.fetchval(
                    """INSERT INTO ingested_events(
                        id, job_id, provider, idempotency_key, source_event_id,
                        event_type, entity_type, entity_id, source_updated_at, payload
                    ) VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)
                    ON CONFLICT(provider, idempotency_key) DO NOTHING
                    RETURNING id""",
                    event_id,
                    UUID(event.job_id) if event.job_id else None,
                    event.provider,
                    event.idempotency_key,
                    event.source_event_id,
                    event.event_type,
                    event.entity_type,
                    event.entity_id,
                    event.source_updated_at,
                    _json(event.payload),
                )
                if inserted is None:
                    return False
                await connection.execute(
                    """INSERT INTO unified_entities(
                        provider, entity_type, entity_id, payload, source_updated_at, last_event_id
                    ) VALUES($1, $2, $3, $4::jsonb, $5, $6)
                    ON CONFLICT(provider, entity_type, entity_id) DO UPDATE SET
                      payload = EXCLUDED.payload,
                      source_updated_at = EXCLUDED.source_updated_at,
                      last_event_id = EXCLUDED.last_event_id,
                      version = unified_entities.version + 1,
                      updated_at = now()
                    WHERE (
                      EXCLUDED.source_updated_at IS NOT NULL AND (
                        unified_entities.source_updated_at IS NULL OR
                        EXCLUDED.source_updated_at > unified_entities.source_updated_at
                      )
                    ) OR (
                      EXCLUDED.source_updated_at IS NULL AND unified_entities.source_updated_at IS NULL
                    )""",
                    event.provider,
                    event.entity_type,
                    event.entity_id,
                    _json(event.payload),
                    event.source_updated_at,
                    event_id,
                )
                return True


class CursorRepository:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def get(self, connector_key: str, scope: str) -> tuple[Any, int]:
        async with self.pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT cursor, version FROM sync_cursors WHERE connector_key = $1 AND scope = $2",
                connector_key,
                scope,
            )
        if row is None:
            return None, 0
        value = row["cursor"]
        if isinstance(value, str):
            value = json.loads(value)
        return value, int(row["version"])

    async def advance(
        self,
        connector_key: str,
        scope: str,
        cursor: Any,
        expected_version: int,
    ) -> int:
        async with self.pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                """INSERT INTO sync_cursors(connector_key, scope, cursor, version)
                    SELECT $1, $2, $3::jsonb, 1
                    WHERE $4 = 0 OR EXISTS (
                        SELECT 1 FROM sync_cursors WHERE connector_key = $1 AND scope = $2
                    )
                    ON CONFLICT(connector_key, scope) DO UPDATE SET
                      cursor = EXCLUDED.cursor,
                      version = sync_cursors.version + 1,
                      updated_at = now()
                    WHERE sync_cursors.version = $4
                    RETURNING version""",
                connector_key,
                scope,
                _json(cursor) if cursor is not None else "null",
                expected_version,
            )
            if row is None:
                raise RuntimeError("cursor compare-and-set conflict")
            return int(row["version"])


def _job_from_row(row: asyncpg.Record) -> EnqueuedJob:
    created_at = row["created_at"]
    if not isinstance(created_at, datetime):
        raise TypeError("database returned a non-datetime created_at")
    return EnqueuedJob(
        id=str(row["id"]),
        idempotency_key=str(row["idempotency_key"]),
        provider=str(row["provider"]),
        source_kind=str(row["source_kind"]),
        status=str(row["status"]),
        attempts=int(row["attempts"]),
        created_at=created_at,
    )
