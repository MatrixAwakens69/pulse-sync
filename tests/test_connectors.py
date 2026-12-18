import asyncio
import unittest

import httpx

from pulsesync.connectors.base import (
    ConnectorHTTPError,
    ConnectorTimeoutError,
    ConnectorValidationError,
)
from pulsesync.connectors.event_stream import WebhookEventStreamConnector
from pulsesync.connectors.rest import RestConnector, RestConnectorConfig
from pulsesync.mock_upstream import app as mock_upstream_app
from pulsesync.normalization.mappers import (
    NormalizationError,
    canonical_digest,
    normalize_rest_record,
)


class RestConnectorTest(unittest.IsolatedAsyncioTestCase):
    async def test_fetch_page_and_cursor(self) -> None:
        requests: list[httpx.Request] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(
                200,
                json={"items": [{"id": "1"}], "next_cursor": "next"},
            )

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        connector = RestConnector(
            RestConnectorConfig(key="crm", base_url="https://upstream.test", page_size=20),
            client,
        )
        try:
            page = await connector.fetch_page("cursor-1")
        finally:
            await client.aclose()
        self.assertEqual(page.items, ({"id": "1"},))
        self.assertEqual(page.next_cursor, "next")
        self.assertEqual(requests[0].url.params["cursor"], "cursor-1")
        self.assertEqual(requests[0].url.params["limit"], "20")

    async def test_rate_limit_retains_retry_after_header(self) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(429, headers={"Retry-After": "3"})

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        connector = RestConnector(
            RestConnectorConfig(key="crm", base_url="https://upstream.test"), client
        )
        try:
            with self.assertRaises(ConnectorHTTPError) as caught:
                await connector.fetch_page(None)
        finally:
            await client.aclose()
        self.assertEqual(caught.exception.status_code, 429)
        self.assertEqual(caught.exception.retry_after, "3")
        self.assertTrue(caught.exception.retryable)

    async def test_malformed_pages_and_oversized_response_are_rejected(self) -> None:
        async def malformed_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"not-json")

        client = httpx.AsyncClient(transport=httpx.MockTransport(malformed_handler))
        connector = RestConnector(
            RestConnectorConfig(key="crm", base_url="https://upstream.test"), client
        )
        try:
            with self.assertRaises(ConnectorValidationError):
                await connector.fetch_page(None)
        finally:
            await client.aclose()

        async def large_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"items": [], "padding": "x" * 2000})

        client = httpx.AsyncClient(transport=httpx.MockTransport(large_handler))
        connector = RestConnector(
            RestConnectorConfig(
                key="crm", base_url="https://upstream.test", response_limit_bytes=1024
            ),
            client,
        )
        try:
            with self.assertRaises(ConnectorValidationError):
                await connector.fetch_page(None)
        finally:
            await client.aclose()

    async def test_total_timeout_is_enforced(self) -> None:
        async def slow_handler(request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.05)
            return httpx.Response(200, json={"items": [], "next_cursor": None})

        client = httpx.AsyncClient(transport=httpx.MockTransport(slow_handler))
        connector = RestConnector(
            RestConnectorConfig(key="crm", base_url="https://upstream.test", timeout_total=0.005),
            client,
        )
        try:
            with self.assertRaises(ConnectorTimeoutError):
                await connector.fetch_page(None)
        finally:
            await client.aclose()

    def test_connector_config_rejects_embedded_credentials_and_bad_pages(self) -> None:
        with self.assertRaises(ValueError):
            RestConnectorConfig(key="x", base_url="https://user:pass@example.test")
        with self.assertRaises(ValueError):
            RestConnectorConfig(key="x", base_url="http://localhost", page_size=0)

    async def test_mock_upstream_paginates_fixture_records(self) -> None:
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mock_upstream_app), base_url="http://fixture"
        )
        connector = RestConnector(
            RestConnectorConfig(key="fixture", base_url="http://fixture", page_size=2), client
        )
        try:
            first_page = await connector.fetch_page(None)
            second_page = await connector.fetch_page(first_page.next_cursor)
            third_page = await connector.fetch_page(second_page.next_cursor)
        finally:
            await client.aclose()
        self.assertEqual(len(first_page.items), 2)
        self.assertEqual(len(second_page.items), 2)
        self.assertEqual(len(third_page.items), 1)
        self.assertIsNone(third_page.next_cursor)
        self.assertEqual(third_page.resume_cursor, "4")


class NormalizationTest(unittest.TestCase):
    def test_digest_is_key_order_independent(self) -> None:
        self.assertEqual(canonical_digest({"b": 2, "a": 1}), canonical_digest({"a": 1, "b": 2}))

    def test_rest_record_maps_to_canonical_event(self) -> None:
        event = normalize_rest_record(
            "fixture-crm",
            {
                "event_id": "evt-1",
                "event_type": "contact.updated",
                "entity_id": "contact-1",
                "updated_at": "2026-01-02T10:00:00Z",
                "data": {"name": "Avery"},
            },
        )
        self.assertEqual(event.provider, "fixture-crm")
        self.assertEqual(event.idempotency_key, "event:fixture-crm:evt-1")
        self.assertEqual(event.entity_type, "contact")
        self.assertEqual(event.payload, {"name": "Avery"})
        self.assertEqual(event.source_updated_at.isoformat(), "2026-01-02T10:00:00+00:00")

    def test_entity_id_is_not_mistaken_for_event_id(self) -> None:
        original = {
            "id": "contact-1",
            "event_type": "contact.updated",
            "updated_at": "2026-01-02T10:00:00Z",
            "data": {"name": "Avery"},
        }
        changed = {
            **original,
            "updated_at": "2026-01-03T10:00:00Z",
            "data": {"name": "Morgan"},
        }
        first_event = normalize_rest_record("fixture-crm", original)
        second_event = normalize_rest_record("fixture-crm", changed)
        self.assertIsNone(first_event.source_event_id)
        self.assertNotEqual(first_event.idempotency_key, second_event.idempotency_key)

    def test_webhook_stream_connector_rejects_invalid_record(self) -> None:
        connector = WebhookEventStreamConnector("provider-a")
        with self.assertRaises(NormalizationError):
            connector.normalize({"data": {"name": "missing required fields"}})


if __name__ == "__main__":
    unittest.main()
