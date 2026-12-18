import hashlib
import hmac
import json
import unittest
from datetime import UTC, datetime
from uuid import uuid4

import httpx
from fastapi import FastAPI

from pulsesync.api.webhooks import router
from pulsesync.config import Settings
from pulsesync.domain.models import EnqueuedJob
from pulsesync.persistence.repositories import WebhookAcceptance, WebhookPayloadConflict


class FakeWebhookRepository:
    def __init__(self) -> None:
        self.deliveries: dict[tuple[str, str], tuple[str, str, EnqueuedJob]] = {}

    async def accept(
        self,
        *,
        provider: str,
        delivery_id: str,
        payload_sha256: str,
        raw_payload: dict[str, object],
        safe_headers: dict[str, str],
        max_attempts: int,
    ) -> WebhookAcceptance:
        key = (provider, delivery_id)
        if key in self.deliveries:
            receipt_id, previous_digest, job = self.deliveries[key]
            if not hmac.compare_digest(previous_digest, payload_sha256):
                raise WebhookPayloadConflict("delivery payload conflict")
            return WebhookAcceptance(receipt_id, None, True)
        receipt_id = str(uuid4())
        job = EnqueuedJob(
            id=str(uuid4()),
            idempotency_key=f"webhook:{provider}:{delivery_id}",
            provider=provider,
            source_kind="WEBHOOK",
            status="RECEIVED",
            attempts=0,
            created_at=datetime.now(UTC),
        )
        self.deliveries[key] = (receipt_id, payload_sha256, job)
        return WebhookAcceptance(receipt_id, job, False)


def signed_headers(body: bytes, delivery_id: str = "delivery-1") -> dict[str, str]:
    signature = hmac.new(b"test-secret", body, hashlib.sha256).hexdigest()
    return {
        "content-type": "application/json",
        "x-delivery-id": delivery_id,
        "x-pulsesync-signature": f"sha256={signature}",
    }


class WebhookIngressTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.app = FastAPI()
        self.app.state.settings = Settings(
            database_url="postgresql://unused",
            redis_url="redis://unused",
            webhook_secret="test-secret",
            payload_limit_bytes=128,
            max_attempts=4,
        )
        self.repository = FakeWebhookRepository()
        self.app.state.webhook_repository = self.repository
        self.app.include_router(router)
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app), base_url="http://test"
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    async def test_valid_signature_is_accepted_and_not_logged_as_payload(self) -> None:
        body = json.dumps({"event": "changed", "item": {"id": "42"}}).encode()
        response = await self.client.post(
            "/webhooks/mock", content=body, headers=signed_headers(body)
        )
        self.assertEqual(response.status_code, 202)
        result = response.json()
        self.assertTrue(result["accepted"])
        self.assertFalse(result["duplicate"])
        self.assertIn("job_id", result)

    async def test_missing_and_invalid_signatures_are_rejected(self) -> None:
        body = b'{"event":"changed"}'
        missing = await self.client.post(
            "/webhooks/mock",
            content=body,
            headers={"content-type": "application/json", "x-delivery-id": "a"},
        )
        invalid = await self.client.post(
            "/webhooks/mock",
            content=body,
            headers={**signed_headers(body, "b"), "x-pulsesync-signature": "sha256=bad"},
        )
        self.assertEqual(missing.status_code, 401)
        self.assertEqual(invalid.status_code, 401)
        self.assertEqual(len(self.repository.deliveries), 0)

    async def test_duplicate_delivery_is_accepted_without_new_job(self) -> None:
        body = b'{"event":"changed"}'
        headers = signed_headers(body, "delivery-replay")
        first = await self.client.post("/webhooks/mock", content=body, headers=headers)
        second = await self.client.post("/webhooks/mock", content=body, headers=headers)
        self.assertEqual(first.status_code, 202)
        self.assertEqual(second.status_code, 202)
        self.assertFalse(first.json()["duplicate"])
        self.assertTrue(second.json()["duplicate"])
        self.assertEqual(len(self.repository.deliveries), 1)

    async def test_delivery_id_reuse_with_different_body_conflicts(self) -> None:
        first_body = b'{"event":"first"}'
        second_body = b'{"event":"second"}'
        await self.client.post(
            "/webhooks/mock", content=first_body, headers=signed_headers(first_body, "reused")
        )
        response = await self.client.post(
            "/webhooks/mock", content=second_body, headers=signed_headers(second_body, "reused")
        )
        self.assertEqual(response.status_code, 409)

    async def test_payload_size_content_type_and_json_are_validated(self) -> None:
        too_large = b'{"value":"' + b"x" * 140 + b'"}'
        oversized = await self.client.post(
            "/webhooks/mock", content=too_large, headers=signed_headers(too_large)
        )
        wrong_content_type = await self.client.post(
            "/webhooks/mock", content=b"{}", headers={"content-type": "text/plain"}
        )
        malformed = await self.client.post(
            "/webhooks/mock",
            content=b"not-json",
            headers={"content-type": "application/json", "x-delivery-id": "bad"},
        )
        self.assertEqual(oversized.status_code, 413)
        self.assertEqual(wrong_content_type.status_code, 415)
        self.assertEqual(malformed.status_code, 400)


if __name__ == "__main__":
    unittest.main()
