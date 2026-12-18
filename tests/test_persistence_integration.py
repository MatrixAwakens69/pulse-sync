import asyncio
import hashlib
import os
import unittest
from datetime import UTC, datetime
from uuid import uuid4

import asyncpg
import httpx

from pulsesync.connectors.base import ConnectorPage
from pulsesync.connectors.rest import RestConnector, RestConnectorConfig
from pulsesync.domain.models import UnifiedEvent
from pulsesync.mock_upstream import app as mock_upstream_app
from pulsesync.persistence.migrations import MigrationRunner
from pulsesync.persistence.repositories import (
    ConnectorRepository,
    CursorRepository,
    EventRepository,
    JobRepository,
    SyncRunRepository,
    WebhookPayloadConflict,
    WebhookRepository,
)
from pulsesync.workers.sync import SyncRunner


class FixtureConnector:
    def __init__(self, key: str, pages: dict[str | None, ConnectorPage]) -> None:
        self.key = key
        self.pages = pages
        self.cursors: list[str | None] = []

    async def fetch_page(self, cursor: str | None) -> ConnectorPage:
        self.cursors.append(cursor)
        return self.pages[cursor]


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
                "DELETE FROM unified_entities WHERE provider = $1 AND entity_id = $2",
                self.provider,
                "entity-1",
            )
            await connection.execute(
                "DELETE FROM ingested_events WHERE provider = $1", self.provider
            )
            await connection.execute(
                "DELETE FROM sync_runs WHERE connector_key = $1", self.connector_key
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


if __name__ == "__main__":
    unittest.main()
