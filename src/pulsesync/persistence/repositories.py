import hmac
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any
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
            return await connection.fetch(
                "SELECT connector_key, kind, enabled, config, created_at, updated_at "
                "FROM connectors ORDER BY connector_key"
            )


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
                    VALUES($1, $2, $3::jsonb, 1)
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
