import asyncio
import hashlib
import os
import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
from fastapi import FastAPI

from pulsesync.api.operations import router as operations_router
from pulsesync.connectors.base import ConnectorHTTPError, ConnectorPage
from pulsesync.connectors.rest import RestConnector, RestConnectorConfig
from pulsesync.domain.models import UnifiedEvent
from pulsesync.mock_upstream import app as mock_upstream_app
from pulsesync.persistence.migrations import MigrationRunner
from pulsesync.persistence.repositories import (
    ConnectorRepository,
    CursorRepository,
    EventRepository,
    JobRepository,
    LeaseLost,
    SyncRunRepository,
    WebhookPayloadConflict,
    WebhookRepository,
)
from pulsesync.resilience.circuit_breaker import CircuitBreaker
from pulsesync.resilience.rate_limiter import DistributedRateLimiter
from pulsesync.workers.jobs import JobWorker
from pulsesync.workers.sync import SyncRunner


class FixtureConnector:
    def __init__(self, key: str, pages: dict[str | None, ConnectorPage]) -> None:
        self.key = key
        self.pages = pages
        self.cursors: list[str | None] = []

    async def fetch_page(self, cursor: str | None) -> ConnectorPage:
        self.cursors.append(cursor)
        return self.pages[cursor]


class OneFailureConnector:
    def __init__(self, key: str, error: ConnectorHTTPError, page: ConnectorPage) -> None:
        self.key = key
        self.error = error
        self.page = page
        self.calls = 0

    async def fetch_page(self, cursor: str | None) -> ConnectorPage:
        self.calls += 1
        if self.calls == 1:
            raise self.error
        return self.page


class PostgreSQLPersistenceIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        dsn = os.getenv(
            "PULSESYNC_TEST_DATABASE_URL",
            "postgresql://pulsesync:pulsesync@127.0.0.1:5432/pulsesync",
        )
        try:
            self.pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3, timeout=2)
        except (TimeoutError, OSError, asyncpg.PostgresError) as error:
            self.skipTest(f"PostgreSQL integration service unavailable: {error}")
        self.key = f"test-{uuid4()}"
        self.provider = self.key
        self.connector_key = self.key
        self.job_repo = JobRepository(self.pool)
        self.event_repo = EventRepository(self.pool)
        self.cursor_repo = CursorRepository(self.pool)
        self.connector_repo = ConnectorRepository(self.pool)
        self.webhook_repo = WebhookRepository(self.pool, self.job_repo)
        await MigrationRunner.from_project_root().apply(self.pool)
        await self.connector_repo.upsert(self.connector_key, "REST_POLL", {"test": True})

    async def asyncTearDown(self) -> None:
        if not hasattr(self, "pool"):
            return
        async with self.pool.acquire() as connection:
            await connection.execute(
                "DELETE FROM unified_entities WHERE provider = $1",
                self.provider,
            )
            await connection.execute(
                "DELETE FROM ingested_events WHERE provider = $1", self.provider
            )
            await connection.execute(
                "DELETE FROM sync_runs WHERE connector_key = $1", self.connector_key
            )
            await connection.execute(
                """DELETE FROM dead_letter_items WHERE job_id IN (
                    SELECT id FROM ingestion_jobs WHERE provider = $1
                )""",
                self.provider,
            )
            await connection.execute(
                "DELETE FROM ingestion_jobs WHERE provider = $1", self.provider
            )
            await connection.execute(
                "DELETE FROM webhook_receipts WHERE provider = $1", self.provider
            )
            await connection.execute(
                "DELETE FROM sync_cursors WHERE connector_key = $1", self.connector_key
            )
            await connection.execute(
                "DELETE FROM connector_health WHERE connector_key = $1", self.connector_key
            )
            await connection.execute(
                "DELETE FROM connectors WHERE connector_key = $1", self.connector_key
            )
        await self.pool.close()

    async def test_migrations_are_idempotent_and_tables_exist(self) -> None:
        applied = await MigrationRunner.from_project_root().apply(self.pool)
        self.assertEqual(applied, [])
        async with self.pool.acquire() as connection:
            tables = await connection.fetchval(
                """SELECT count(*) FROM information_schema.tables
                WHERE table_schema = 'public' AND table_name IN (
                  'connectors', 'sync_runs', 'sync_cursors', 'webhook_receipts',
                  'ingestion_jobs', 'ingested_events', 'unified_entities',
                  'dead_letter_items', 'outbox_events', 'connector_health'
                )"""
            )
        self.assertEqual(tables, 10)

    async def test_job_dedup_cursor_cas_and_event_version_guard(self) -> None:
        job, inserted = await self.job_repo.enqueue(
            idempotency_key=f"{self.key}:job",
            provider=self.provider,
            source_kind="REST_POLL",
            payload={"value": 1},
            max_attempts=3,
        )
        same_job, duplicate_inserted = await self.job_repo.enqueue(
            idempotency_key=f"{self.key}:job",
            provider=self.provider,
            source_kind="REST_POLL",
            payload={"value": 2},
            max_attempts=3,
        )
        self.assertTrue(inserted)
        self.assertFalse(duplicate_inserted)
        self.assertEqual(job.id, same_job.id)

        self.assertEqual(
            await self.cursor_repo.advance(self.connector_key, "items", {"page": 2}, 0), 1
        )
        with self.assertRaisesRegex(RuntimeError, "compare-and-set"):
            await self.cursor_repo.advance(self.connector_key, "items", {"page": 1}, 0)
        cursor, version = await self.cursor_repo.get(self.connector_key, "items")
        self.assertEqual(cursor, {"page": 2})
        self.assertEqual(version, 1)

        newer_time = datetime(2026, 12, 1, tzinfo=UTC)
        older_time = datetime(2026, 11, 1, tzinfo=UTC)
        newer_event = UnifiedEvent(
            provider=self.provider,
            idempotency_key=f"{self.key}:event-new",
            event_type="updated",
            entity_type="ticket",
            entity_id="entity-1",
            payload={"title": "new"},
            source_updated_at=newer_time,
            job_id=job.id,
        )
        older_event = UnifiedEvent(
            provider=self.provider,
            idempotency_key=f"{self.key}:event-old",
            event_type="updated",
            entity_type="ticket",
            entity_id="entity-1",
            payload={"title": "old"},
            source_updated_at=older_time,
            job_id=job.id,
        )
        self.assertTrue(await self.event_repo.persist(newer_event))
        self.assertFalse(await self.event_repo.persist(newer_event))
        self.assertTrue(await self.event_repo.persist(older_event))
        async with self.pool.acquire() as connection:
            entity = await connection.fetchrow(
                "SELECT payload, version FROM unified_entities WHERE provider = $1 AND entity_id = $2",
                self.provider,
                "entity-1",
            )
        self.assertIsNotNone(entity)
        payload = entity["payload"]
        if isinstance(payload, str):
            import json

            payload = json.loads(payload)
        self.assertEqual(payload, {"title": "new"})
        self.assertEqual(entity["version"], 1)

    async def test_concurrent_duplicate_webhook_receipts_create_one_job(self) -> None:
        raw_payload = {"event": "changed", "id": "record-1"}
        payload_digest = hashlib.sha256(b'{"event":"changed","id":"record-1"}').hexdigest()

        async def accept() -> object:
            return await self.webhook_repo.accept(
                provider=self.provider,
                delivery_id="concurrent-delivery",
                payload_sha256=payload_digest,
                raw_payload=raw_payload,
                safe_headers={"content-type": "application/json"},
                max_attempts=4,
            )

        results = await asyncio.gather(*(accept() for _ in range(24)))
        self.assertEqual(sum(not result.duplicate for result in results), 1)
        self.assertEqual(len({result.receipt_id for result in results}), 1)
        self.assertEqual(len({result.job.id for result in results if result.job is not None}), 1)

        with self.assertRaises(WebhookPayloadConflict):
            await self.webhook_repo.accept(
                provider=self.provider,
                delivery_id="concurrent-delivery",
                payload_sha256="0" * 64,
                raw_payload={"event": "different"},
                safe_headers={},
                max_attempts=4,
            )

    async def test_paginated_sync_commits_jobs_and_resume_cursor(self) -> None:
        first = {
            "event_id": f"{self.key}-event-1",
            "event_type": "contact.created",
            "entity_type": "contact",
            "entity_id": "contact-1",
            "data": {"id": "contact-1", "name": "Avery"},
        }
        second = {
            "event_id": f"{self.key}-event-2",
            "event_type": "contact.created",
            "entity_type": "contact",
            "entity_id": "contact-2",
            "data": {"id": "contact-2", "name": "Morgan"},
        }
        connector = FixtureConnector(
            self.connector_key,
            {
                None: ConnectorPage((first,), "page-2"),
                "page-2": ConnectorPage((second,), None, "page-2"),
            },
        )
        runner = SyncRunner(self.pool, max_attempts=3, lease_seconds=30)
        result = await runner.run(connector, "contacts")
        self.assertEqual(result.pages_processed, 2)
        self.assertEqual(result.jobs_enqueued, 2)
        self.assertEqual(result.cursor, "page-2")
        self.assertEqual(connector.cursors, [None, "page-2"])

        resumed = FixtureConnector(
            self.connector_key,
            {"page-2": ConnectorPage((), None, "page-2")},
        )
        second_result = await runner.run(resumed, "contacts")
        self.assertEqual(resumed.cursors, ["page-2"])
        self.assertEqual(second_result.jobs_enqueued, 0)
        async with self.pool.acquire() as connection:
            jobs_count = await connection.fetchval(
                "SELECT count(*) FROM ingestion_jobs WHERE provider = $1", self.provider
            )
            successful_runs = await connection.fetchval(
                "SELECT count(*) FROM sync_runs WHERE connector_key = $1 AND status = 'SUCCEEDED'",
                self.connector_key,
            )
        self.assertEqual(jobs_count, 2)
        self.assertEqual(successful_runs, 2)

    async def test_real_rest_connector_pages_commit_to_postgres(self) -> None:
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mock_upstream_app), base_url="http://fixture"
        )
        connector = RestConnector(
            RestConnectorConfig(key=self.connector_key, base_url="http://fixture", page_size=2),
            client,
        )
        try:
            result = await SyncRunner(self.pool, max_attempts=3, lease_seconds=30).run(
                connector, "fixture"
            )
        finally:
            await client.aclose()
        self.assertEqual(result.pages_processed, 3)
        self.assertEqual(result.jobs_enqueued, 5)
        self.assertEqual(result.cursor, "4")

    async def test_sync_retries_upstream_errors_and_honors_retry_after(self) -> None:
        record = {
            "event_id": f"{self.key}-retry-event",
            "event_type": "ticket.updated",
            "entity_type": "ticket",
            "entity_id": "ticket-retry",
            "data": {"title": "retried"},
        }
        for error in (ConnectorHTTPError(503), ConnectorHTTPError(429, "0")):
            record["event_id"] = f"{self.key}-retry-event-{error.status_code}"
            connector = OneFailureConnector(
                self.connector_key, error, ConnectorPage((record,), None)
            )
            result = await SyncRunner(
                self.pool,
                max_attempts=3,
                lease_seconds=30,
                max_fetch_attempts=2,
            ).run(connector, f"retry-{error.status_code}")
            self.assertEqual(connector.calls, 2)
            self.assertEqual(result.jobs_enqueued, 1)
        async with self.pool.acquire() as connection:
            health = await connection.fetchrow(
                "SELECT breaker_state, consecutive_failures FROM connector_health WHERE connector_key = $1",
                self.connector_key,
            )
        self.assertEqual(health["breaker_state"], "CLOSED")
        self.assertEqual(health["consecutive_failures"], 0)

    async def test_cursor_conflict_rolls_back_page_jobs(self) -> None:
        runs = SyncRunRepository(self.pool)
        owner = f"test-owner-{uuid4()}"
        run_id = await runs.begin(self.connector_key, "rollback", owner, 30)
        with self.assertRaisesRegex(RuntimeError, "cursor compare-and-set"):
            await runs.commit_page(
                run_id=run_id,
                owner=owner,
                connector_key=self.connector_key,
                scope="rollback",
                records=((f"{self.key}:must-rollback", {"id": "record"}),),
                next_cursor="next",
                expected_cursor_version=5,
                max_attempts=3,
                lease_seconds=30,
            )
        async with self.pool.acquire() as connection:
            job_count = await connection.fetchval(
                "SELECT count(*) FROM ingestion_jobs WHERE idempotency_key = $1",
                f"{self.key}:must-rollback",
            )
            cursor_count = await connection.fetchval(
                "SELECT count(*) FROM sync_cursors WHERE connector_key = $1 AND scope = 'rollback'",
                self.connector_key,
            )
        self.assertEqual(job_count, 0)
        self.assertEqual(cursor_count, 0)
        await runs.fail(run_id, owner, "TEST_ABORT", "expected test failure")

    async def test_job_claim_failure_dlq_and_replay_are_durable(self) -> None:
        original, _ = await self.job_repo.enqueue(
            idempotency_key=f"{self.key}:worker-job",
            provider=self.provider,
            source_kind="WEBHOOK",
            payload={"event_type": "ticket.updated", "entity_id": "entity-1"},
            max_attempts=1,
        )
        first_claim = await self.job_repo.claim_batch(
            f"worker-{self.key}", limit=1, lease_seconds=30, provider=self.provider
        )
        self.assertEqual([claim.id for claim in first_claim], [original.id])
        await self.job_repo.mark_processing(original.id, f"worker-{self.key}")
        with self.assertRaises(LeaseLost):
            await self.job_repo.fail(
                original.id,
                "another-worker",
                failure_code="TEST_FAILURE",
                reason="not the lease owner",
                retryable=False,
                retry_delay_seconds=0,
            )
        await self.job_repo.fail(
            original.id,
            f"worker-{self.key}",
            failure_code="INVALID_EVENT",
            reason="test payload is intentionally invalid",
            retryable=False,
            retry_delay_seconds=0,
        )
        dlq_items = await self.job_repo.list_dead_letters(status="OPEN")
        item = next(row for row in dlq_items if str(row["job_id"]) == original.id)
        replay = await self.job_repo.request_replay(str(item["id"]), max_attempts=2)

        replay_claims = await self.job_repo.claim_batch(
            f"replay-worker-{self.key}", limit=1, lease_seconds=30, provider=self.provider
        )
        self.assertEqual([claim.id for claim in replay_claims], [replay.id])
        await self.job_repo.mark_processing(replay.id, f"replay-worker-{self.key}")
        retry_state = await self.job_repo.fail(
            replay.id,
            f"replay-worker-{self.key}",
            failure_code="TEMPORARY_FAILURE",
            reason="temporary replay failure",
            retryable=True,
            retry_delay_seconds=0,
        )
        self.assertEqual(retry_state.value, "RETRY_WAIT")
        replay_claims = await self.job_repo.claim_batch(
            f"replay-worker-{self.key}", limit=1, lease_seconds=30, provider=self.provider
        )
        self.assertEqual([claim.id for claim in replay_claims], [replay.id])
        await self.job_repo.mark_processing(replay.id, f"replay-worker-{self.key}")
        event = UnifiedEvent(
            provider=self.provider,
            idempotency_key=f"{self.key}:replayed-event",
            event_type="ticket.updated",
            entity_type="ticket",
            entity_id="entity-1",
            payload={"title": "replayed"},
            job_id=replay.id,
        )
        self.assertTrue(
            await self.event_repo.persist_and_complete_job(
                event, replay.id, f"replay-worker-{self.key}"
            )
        )
        async with self.pool.acquire() as connection:
            state = await connection.fetchrow(
                """SELECT status, resolved_at FROM dead_letter_items WHERE id = $1""",
                item["id"],
            )
            replay_state = await connection.fetchval(
                "SELECT status FROM ingestion_jobs WHERE id = $1", replay.id
            )
        self.assertEqual(state["status"], "RESOLVED")
        self.assertIsNotNone(state["resolved_at"])
        self.assertEqual(replay_state, "SUCCEEDED")

    async def test_webhook_job_worker_persists_event_and_receipt_status(self) -> None:
        acceptance = await self.webhook_repo.accept(
            provider=self.provider,
            delivery_id="worker-e2e-delivery",
            payload_sha256="a" * 64,
            raw_payload={
                "event_id": "worker-e2e-event",
                "event_type": "ticket.updated",
                "entity_id": "entity-1",
                "data": {"title": "from worker"},
            },
            safe_headers={"content-type": "application/json"},
            max_attempts=3,
        )
        self.assertIsNotNone(acceptance.job)
        worker = JobWorker(self.pool, claim_size=1, lease_seconds=30)
        claims = await worker.jobs.claim_batch(
            worker.owner, limit=1, lease_seconds=30, provider=self.provider
        )
        self.assertEqual(len(claims), 1)
        await worker._process(claims[0])
        async with self.pool.acquire() as connection:
            job_status = await connection.fetchval(
                "SELECT status FROM ingestion_jobs WHERE id = $1", acceptance.job.id
            )
            receipt_status = await connection.fetchval(
                "SELECT status FROM webhook_receipts WHERE id = $1", acceptance.receipt_id
            )
            event_count = await connection.fetchval(
                "SELECT count(*) FROM ingested_events WHERE job_id = $1", acceptance.job.id
            )
        self.assertEqual(job_status, "SUCCEEDED")
        self.assertEqual(receipt_status, "PROCESSED")
        self.assertEqual(event_count, 1)

    async def test_stale_job_lease_is_reclaimed_and_rate_limiter_falls_back_to_postgres(
        self,
    ) -> None:
        job, _ = await self.job_repo.enqueue(
            idempotency_key=f"{self.key}:stale-job",
            provider=self.provider,
            source_kind="REST_POLL",
            payload={"event_type": "ticket.updated", "entity_id": "entity-1"},
            max_attempts=2,
        )
        first = await self.job_repo.claim_batch(
            "stale-worker-1", limit=1, lease_seconds=30, provider=self.provider
        )
        self.assertEqual(first[0].id, job.id)
        async with self.pool.acquire() as connection:
            await connection.execute(
                "UPDATE ingestion_jobs SET lease_until = now() - interval '1 second' WHERE id = $1",
                job.id,
            )
        reclaimed = await self.job_repo.claim_batch(
            "stale-worker-2", limit=1, lease_seconds=30, provider=self.provider
        )
        self.assertEqual(reclaimed[0].id, job.id)
        self.assertEqual(reclaimed[0].attempts, 2)

        limiter = DistributedRateLimiter(
            capacity=1, refill_per_second=0.01, redis=None, pool=self.pool
        )
        self.assertEqual(await limiter.take(f"limit-{self.key}"), 0.0)
        self.assertGreater(await limiter.take(f"limit-{self.key}"), 50.0)
        await limiter.defer(f"limit-{self.key}", 0.05)
        self.assertGreater(await limiter.take(f"limit-{self.key}"), 0.0)

    async def test_circuit_breaker_requires_a_single_half_open_probe(self) -> None:
        breaker = CircuitBreaker(
            self.pool, failure_threshold=1, cooldown_seconds=0.05, probe_lease_seconds=5
        )
        self.assertTrue((await breaker.acquire_permit(self.connector_key, "owner-a")).allowed)
        await breaker.record_failure(self.connector_key, "UPSTREAM_FAILURE")
        self.assertFalse((await breaker.acquire_permit(self.connector_key, "owner-a")).allowed)
        async with self.pool.acquire() as connection:
            await connection.execute(
                "UPDATE connector_health SET opened_until = now() - interval '1 second' "
                "WHERE connector_key = $1",
                self.connector_key,
            )
        probe = await breaker.acquire_permit(self.connector_key, "owner-a")
        self.assertTrue(probe.allowed)
        self.assertFalse((await breaker.acquire_permit(self.connector_key, "owner-b")).allowed)
        await breaker.record_success(self.connector_key)
        self.assertTrue((await breaker.acquire_permit(self.connector_key, "owner-b")).allowed)

    async def test_operations_api_authenticates_and_redacts_connector_secrets(self) -> None:
        app = FastAPI()
        app.include_router(operations_router)
        app.state.db = self.pool
        app.state.settings = SimpleNamespace(operations_token="test-operations-token")
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://operations.test"
        ) as client:
            denied = await client.post(
                "/operations/connectors",
                json={
                    "connector_key": self.connector_key,
                    "kind": "REST_POLL",
                    "config": {"service_token": "never-return-this"},
                },
            )
            self.assertEqual(denied.status_code, 401)
            accepted = await client.post(
                "/operations/connectors",
                headers={"X-Operations-Token": "test-operations-token"},
                json={
                    "connector_key": self.connector_key,
                    "kind": "REST_POLL",
                    "config": {"service_token": "never-return-this"},
                },
            )
        self.assertEqual(accepted.status_code, 201)
        self.assertEqual(accepted.json()["config"]["service_token"], "[REDACTED]")


if __name__ == "__main__":
    unittest.main()
