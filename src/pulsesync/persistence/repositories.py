import hmac
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast
from uuid import UUID, uuid4

import asyncpg

from ..domain.models import EnqueuedJob, UnifiedEvent
from ..domain.states import DlqState, JobState, transition


@dataclass(frozen=True, slots=True)
class WebhookAcceptance:
    receipt_id: str
    job: EnqueuedJob | None
    duplicate: bool


class WebhookPayloadConflict(ValueError):
    """A delivery identifier was reused with a different payload digest."""


class LeaseLost(RuntimeError):
    """The worker no longer owns the job lease and cannot commit a transition."""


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


@dataclass(frozen=True, slots=True)
class JobClaim:
    id: str
    idempotency_key: str
    provider: str
    source_kind: str
    raw_payload: dict[str, Any]
    attempts: int
    max_attempts: int
    replay_of: str | None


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
                    AND lease_until > clock_timestamp()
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
                WHERE id = $1 AND status = 'RUNNING' AND lease_owner = $2
                    AND lease_until > clock_timestamp() RETURNING id""",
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

    async def renew(self, run_id: str, owner: str, lease_seconds: int) -> bool:
        async with self.pool.acquire() as connection:
            renewed = await connection.fetchval(
                """UPDATE sync_runs SET lease_until = clock_timestamp() +
                    ($3 * interval '1 second')
                WHERE id = $1 AND status = 'RUNNING' AND lease_owner = $2
                    AND lease_until > clock_timestamp() RETURNING id""",
                UUID(run_id),
                owner,
                lease_seconds,
            )
            return renewed is not None

    async def list(self, limit: int = 50, offset: int = 0) -> list[asyncpg.Record]:
        _validate_page(limit, offset)
        async with self.pool.acquire() as connection:
            rows = await connection.fetch(
                """SELECT id, connector_key, scope, status, pages_processed, requested_at,
                    started_at, completed_at, failure_code, failure_message
                FROM sync_runs ORDER BY requested_at DESC LIMIT $1 OFFSET $2""",
                limit,
                offset,
            )
            return cast(list[asyncpg.Record], rows)

    async def get(self, run_id: str) -> asyncpg.Record | None:
        async with self.pool.acquire() as connection:
            return await connection.fetchrow(
                """SELECT id, connector_key, scope, status, pages_processed, requested_at,
                    started_at, completed_at, failure_code, failure_message
                FROM sync_runs WHERE id = $1""",
                UUID(run_id),
            )


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _validate_page(limit: int, offset: int) -> None:
    if limit < 1 or limit > 200 or offset < 0:
        raise ValueError("limit must be 1..200 and offset must be non-negative")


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

    async def get(self, connector_key: str) -> asyncpg.Record | None:
        async with self.pool.acquire() as connection:
            return await connection.fetchrow(
                """SELECT connector_key, kind, enabled, config, created_at, updated_at
                FROM connectors WHERE connector_key = $1""",
                connector_key,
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

    async def claim_batch(
        self,
        owner: str,
        *,
        limit: int,
        lease_seconds: int,
        provider: str | None = None,
    ) -> list[JobClaim]:
        if limit < 1 or lease_seconds < 1:
            raise ValueError("claim limit and lease duration must be positive")
        async with self.pool.acquire() as connection, connection.transaction():
            expired = await connection.fetch(
                """SELECT * FROM ingestion_jobs
                WHERE status IN ('CLAIMED', 'PROCESSING') AND lease_until <= clock_timestamp()
                  AND ($1::text IS NULL OR provider = $1)
                ORDER BY lease_until FOR UPDATE SKIP LOCKED""",
                provider,
            )
            for row in expired:
                previous = JobState(str(row["status"]))
                if int(row["attempts"]) >= int(row["max_attempts"]):
                    transition(previous, JobState.DLQED)
                    if row["replay_of"] is not None:
                        await self._mark_replay_failed(
                            connection,
                            row,
                            "WORKER_LEASE_EXHAUSTED",
                            "worker lease expired after the final permitted attempt",
                        )
                    else:
                        await self._insert_dead_letter(
                            connection,
                            row,
                            "WORKER_LEASE_EXHAUSTED",
                            "worker lease expired after the final permitted attempt",
                        )
                    await connection.execute(
                        """UPDATE ingestion_jobs SET status = 'DLQED', lease_owner = NULL,
                            lease_until = NULL, failure_code = 'WORKER_LEASE_EXHAUSTED',
                            last_error = 'worker lease expired after the final permitted attempt',
                            updated_at = now(), completed_at = now() WHERE id = $1""",
                        row["id"],
                    )
                else:
                    transition(previous, JobState.RETRY_WAIT)
                    if row["replay_of"] is not None:
                        dlq_status = await connection.fetchval(
                            "SELECT status FROM dead_letter_items WHERE job_id = $1 FOR UPDATE",
                            row["replay_of"],
                        )
                        if dlq_status is None:
                            raise RuntimeError("replay job refers to a missing DLQ item")
                        if dlq_status == DlqState.REPLAYING.value:
                            transition(DlqState.REPLAYING, DlqState.REPLAY_REQUESTED)
                        elif dlq_status != DlqState.REPLAY_REQUESTED.value:
                            raise RuntimeError(
                                f"cannot recover replay while DLQ state is {dlq_status}"
                            )
                        await connection.execute(
                            """UPDATE dead_letter_items SET status = 'REPLAY_REQUESTED', updated_at = now()
                            WHERE job_id = $1""",
                            row["replay_of"],
                        )
                    await connection.execute(
                        """UPDATE ingestion_jobs SET status = 'RETRY_WAIT', lease_owner = NULL,
                            lease_until = NULL, failure_code = 'WORKER_LEASE_EXPIRED',
                            last_error = 'worker lease expired', available_at = now(), updated_at = now()
                        WHERE id = $1""",
                        row["id"],
                    )

            rows = await connection.fetch(
                """WITH candidates AS (
                    SELECT id FROM ingestion_jobs
                    WHERE status IN ('RECEIVED', 'RETRY_WAIT')
                      AND available_at <= clock_timestamp() AND attempts < max_attempts
                                            AND ($4::text IS NULL OR provider = $4)
                    ORDER BY available_at, created_at
                    FOR UPDATE SKIP LOCKED LIMIT $1
                )
                UPDATE ingestion_jobs AS job SET
                    status = 'CLAIMED', attempts = job.attempts + 1,
                    lease_owner = $2,
                    lease_until = clock_timestamp() + ($3 * interval '1 second'),
                    updated_at = now()
                FROM candidates WHERE job.id = candidates.id
                RETURNING job.id, job.idempotency_key, job.provider, job.source_kind,
                    job.raw_payload, job.attempts, job.max_attempts, job.replay_of""",
                limit,
                owner,
                lease_seconds,
                provider,
            )
            return [_claim_from_row(row) for row in rows]

    async def mark_processing(self, job_id: str, owner: str) -> None:
        async with self.pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                """UPDATE ingestion_jobs SET status = 'PROCESSING', updated_at = now()
                WHERE id = $1 AND status = 'CLAIMED' AND lease_owner = $2
                  AND lease_until > clock_timestamp()
                RETURNING replay_of""",
                UUID(job_id),
                owner,
            )
            if row is None:
                raise LeaseLost("job lease is no longer owned by this worker")
            if row["replay_of"] is not None:
                transition(DlqState.REPLAY_REQUESTED, DlqState.REPLAYING)
                replay_row = await connection.fetchrow(
                    """UPDATE dead_letter_items SET status = 'REPLAYING', updated_at = now()
                    WHERE job_id = $1 AND status = 'REPLAY_REQUESTED' RETURNING id""",
                    row["replay_of"],
                )
                if replay_row is None:
                    raise RuntimeError("replay DLQ item is not in REPLAY_REQUESTED state")

    async def fail(
        self,
        job_id: str,
        owner: str,
        *,
        failure_code: str,
        reason: str,
        retryable: bool,
        retry_delay_seconds: float,
    ) -> JobState:
        async with self.pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                """SELECT * FROM ingestion_jobs WHERE id = $1 AND status = 'PROCESSING'
                    AND lease_owner = $2 AND lease_until > clock_timestamp() FOR UPDATE""",
                UUID(job_id),
                owner,
            )
            if row is None:
                raise LeaseLost("job lease is no longer owned by this worker")
            current = JobState(str(row["status"]))
            can_retry = retryable and int(row["attempts"]) < int(row["max_attempts"])
            target = JobState.RETRY_WAIT if can_retry else JobState.DLQED
            transition(current, target)
            if can_retry:
                if row["replay_of"] is not None:
                    dlq_status = await connection.fetchval(
                        "SELECT status FROM dead_letter_items WHERE job_id = $1 FOR UPDATE",
                        row["replay_of"],
                    )
                    if dlq_status != DlqState.REPLAYING.value:
                        raise RuntimeError("replay DLQ item is not in REPLAYING state")
                    transition(DlqState.REPLAYING, DlqState.REPLAY_REQUESTED)
                    await connection.execute(
                        """UPDATE dead_letter_items SET status = 'REPLAY_REQUESTED', updated_at = now()
                        WHERE job_id = $1""",
                        row["replay_of"],
                    )
                await connection.execute(
                    """UPDATE ingestion_jobs SET status = 'RETRY_WAIT', available_at =
                        clock_timestamp() + ($3 * interval '1 second'), lease_owner = NULL,
                        lease_until = NULL, failure_code = $4, last_error = $5, updated_at = now()
                    WHERE id = $1 AND lease_owner = $2""",
                    UUID(job_id),
                    owner,
                    max(0.0, retry_delay_seconds),
                    failure_code[:128],
                    reason[:1000],
                )
                return target

            if row["replay_of"] is not None:
                await self._mark_replay_failed(connection, row, failure_code, reason)
            else:
                await self._insert_dead_letter(connection, row, failure_code, reason)
            await connection.execute(
                """UPDATE ingestion_jobs SET status = 'DLQED', lease_owner = NULL,
                    lease_until = NULL, failure_code = $3, last_error = $4,
                    updated_at = now(), completed_at = now()
                WHERE id = $1 AND lease_owner = $2""",
                UUID(job_id),
                owner,
                failure_code[:128],
                reason[:1000],
            )
            return target

    async def _insert_dead_letter(
        self,
        connection: asyncpg.Connection,
        row: asyncpg.Record,
        failure_code: str,
        reason: str,
    ) -> None:
        if row["replay_of"] is not None:
            return
        await connection.execute(
            """INSERT INTO dead_letter_items(
                id, job_id, failure_code, failure_reason, attempt_count, raw_payload, status
            ) VALUES($1, $2, $3, $4, $5, $6::jsonb, 'OPEN')
            ON CONFLICT(job_id) DO UPDATE SET
                failure_code = EXCLUDED.failure_code,
                failure_reason = EXCLUDED.failure_reason,
                attempt_count = EXCLUDED.attempt_count,
                status = 'OPEN', updated_at = now()""",
            uuid4(),
            row["id"],
            failure_code[:128],
            reason[:1000],
            int(row["attempts"]),
            _json(_decode_json_object(row["raw_payload"])),
        )

    async def _mark_replay_failed(
        self,
        connection: asyncpg.Connection,
        row: asyncpg.Record,
        failure_code: str,
        reason: str,
    ) -> None:
        dlq = await connection.fetchrow(
            "SELECT status FROM dead_letter_items WHERE job_id = $1 FOR UPDATE",
            row["replay_of"],
        )
        if dlq is None:
            raise RuntimeError("replay job refers to a missing DLQ item")
        current = DlqState(str(dlq["status"]))
        if current in {DlqState.REPLAYING, DlqState.REPLAY_REQUESTED}:
            transition(current, DlqState.OPEN)
        else:
            raise RuntimeError(f"cannot fail replay while DLQ state is {current.value}")
        await connection.execute(
            """UPDATE dead_letter_items SET status = 'OPEN', failure_code = $2,
                failure_reason = $3, attempt_count = attempt_count + 1, updated_at = now()
            WHERE job_id = $1""",
            row["replay_of"],
            failure_code[:128],
            reason[:1000],
        )

    async def request_replay(self, dlq_id: str, max_attempts: int) -> EnqueuedJob:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        async with self.pool.acquire() as connection, connection.transaction():
            dlq = await connection.fetchrow(
                """SELECT dlq.*, job.provider, job.source_kind, job.raw_payload
                FROM dead_letter_items AS dlq JOIN ingestion_jobs AS job ON job.id = dlq.job_id
                WHERE dlq.id = $1 FOR UPDATE OF dlq""",
                UUID(dlq_id),
            )
            if dlq is None:
                raise KeyError("DLQ item not found")
            if dlq["status"] != "OPEN":
                raise ValueError("DLQ item is not available for replay")
            transition(DlqState.OPEN, DlqState.REPLAY_REQUESTED)
            replay_id = uuid4()
            idempotency_key = f"replay:{dlq['job_id']}:{uuid4()}"
            row = await connection.fetchrow(
                """INSERT INTO ingestion_jobs(
                    id, idempotency_key, provider, source_kind, raw_payload, status,
                    max_attempts, replay_of
                ) VALUES($1, $2, $3, $4, $5::jsonb, 'RECEIVED', $6, $7)
                RETURNING id, idempotency_key, provider, source_kind, status, attempts, created_at""",
                replay_id,
                idempotency_key,
                dlq["provider"],
                dlq["source_kind"],
                _json(_decode_json_object(dlq["raw_payload"])),
                max_attempts,
                dlq["job_id"],
            )
            if row is None:
                raise RuntimeError("replay job creation returned no row")
            await connection.execute(
                """UPDATE dead_letter_items SET status = 'REPLAY_REQUESTED',
                    replay_job_id = $2, updated_at = now() WHERE id = $1""",
                UUID(dlq_id),
                replay_id,
            )
            return _job_from_row(row)

    async def list_dead_letters(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[asyncpg.Record]:
        _validate_page(limit, offset)
        allowed_statuses = {"OPEN", "REPLAY_REQUESTED", "REPLAYING", "RESOLVED"}
        if status is not None and status not in allowed_statuses:
            raise ValueError("unsupported dead-letter status")
        async with self.pool.acquire() as connection:
            rows = await connection.fetch(
                """SELECT id, job_id, failure_code, failure_reason, attempt_count, status,
                    replay_job_id, created_at, updated_at, resolved_at
                FROM dead_letter_items WHERE ($1::text IS NULL OR status = $1)
                ORDER BY created_at DESC LIMIT $2 OFFSET $3""",
                status,
                limit,
                offset,
            )
            return cast(list[asyncpg.Record], rows)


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
        async with self.pool.acquire() as connection, connection.transaction():
            return await _persist_event(connection, event)

    async def persist_and_complete_job(self, event: UnifiedEvent, job_id: str, owner: str) -> bool:
        async with self.pool.acquire() as connection, connection.transaction():
            job = await connection.fetchrow(
                """SELECT replay_of, receipt_id FROM ingestion_jobs WHERE id = $1 AND status = 'PROCESSING'
                    AND lease_owner = $2 AND lease_until > clock_timestamp() FOR UPDATE""",
                UUID(job_id),
                owner,
            )
            if job is None:
                raise LeaseLost("job lease is no longer owned by this worker")
            inserted = await _persist_event(connection, event)
            if job["receipt_id"] is not None:
                await connection.execute(
                    "UPDATE webhook_receipts SET status = 'PROCESSED' WHERE id = $1",
                    job["receipt_id"],
                )
            await connection.execute(
                """UPDATE ingestion_jobs SET status = 'SUCCEEDED', lease_owner = NULL,
                    lease_until = NULL, updated_at = now(), completed_at = now()
                WHERE id = $1 AND lease_owner = $2""",
                UUID(job_id),
                owner,
            )
            if job["replay_of"] is not None:
                transition(DlqState.REPLAYING, DlqState.RESOLVED)
                await connection.execute(
                    """UPDATE dead_letter_items SET status = 'RESOLVED', resolved_at = now(),
                        updated_at = now()
                    WHERE job_id = $1""",
                    job["replay_of"],
                )
            return inserted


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


async def _persist_event(connection: asyncpg.Connection, event: UnifiedEvent) -> bool:
    event_id = uuid4()
    inserted = await connection.fetchval(
        """INSERT INTO ingested_events(
            id, job_id, provider, idempotency_key, source_event_id,
            event_type, entity_type, entity_id, source_updated_at, payload
        ) VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)
        ON CONFLICT(provider, idempotency_key) DO NOTHING RETURNING id""",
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
        WHERE (EXCLUDED.source_updated_at IS NOT NULL AND (
            unified_entities.source_updated_at IS NULL OR
            EXCLUDED.source_updated_at > unified_entities.source_updated_at
        )) OR (EXCLUDED.source_updated_at IS NULL AND unified_entities.source_updated_at IS NULL)""",
        event.provider,
        event.entity_type,
        event.entity_id,
        _json(event.payload),
        event.source_updated_at,
        event_id,
    )
    return True


def _decode_json_object(value: Any) -> dict[str, Any]:
    decoded = json.loads(value) if isinstance(value, str) else value
    if not isinstance(decoded, dict):
        raise TypeError("persisted job payload must be a JSON object")
    return decoded


def _claim_from_row(row: asyncpg.Record) -> JobClaim:
    return JobClaim(
        id=str(row["id"]),
        idempotency_key=str(row["idempotency_key"]),
        provider=str(row["provider"]),
        source_kind=str(row["source_kind"]),
        raw_payload=_decode_json_object(row["raw_payload"]),
        attempts=int(row["attempts"]),
        max_attempts=int(row["max_attempts"]),
        replay_of=str(row["replay_of"]) if row["replay_of"] is not None else None,
    )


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
