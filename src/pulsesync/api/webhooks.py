import hashlib
import hmac
import json
import logging
import re
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from starlette.responses import JSONResponse

from ..observability.metrics import METRICS
from ..persistence.repositories import WebhookPayloadConflict, WebhookRepository

router = APIRouter(prefix="/webhooks", tags=["webhooks"])
logger = logging.getLogger(__name__)
_PROVIDER_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")


def verify_hmac_signature(raw_body: bytes, signature: str | None, secret: str) -> bool:
    """Verify X-PulseSync-Signature in the strict sha256=<hex> format."""
    expected = (
        hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest().encode("ascii")
    )
    if signature is None:
        hmac.compare_digest(expected, b"")
        return False
    candidate = signature.strip()
    if not candidate.startswith("sha256="):
        hmac.compare_digest(expected, b"")
        return False
    try:
        supplied = candidate[7:].encode("ascii")
    except UnicodeEncodeError:
        supplied = b""
    return hmac.compare_digest(expected, supplied)


async def read_json_body(request: Request, max_bytes: int) -> tuple[bytes, dict[str, Any]]:
    content_length = request.headers.get("content-length")
    if content_length:
        try:
            declared_length = int(content_length)
        except ValueError as error:
            raise HTTPException(status_code=400, detail="invalid Content-Length") from error
        if declared_length < 0:
            raise HTTPException(status_code=400, detail="invalid Content-Length")
        if declared_length > max_bytes:
            raise HTTPException(status_code=413, detail="payload too large")

    content_type = request.headers.get("content-type", "").split(";", maxsplit=1)[0].strip().lower()
    if content_type != "application/json" and not content_type.endswith("+json"):
        raise HTTPException(status_code=415, detail="Content-Type must be JSON")

    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > max_bytes:
            raise HTTPException(status_code=413, detail="payload too large")
        chunks.append(chunk)
    raw_body = b"".join(chunks)
    try:
        decoded = json.loads(raw_body)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise HTTPException(status_code=400, detail="malformed JSON payload") from error
    if not isinstance(decoded, dict):
        raise HTTPException(status_code=400, detail="JSON payload must be an object")
    return raw_body, decoded


@router.post("/{provider}", status_code=202)
async def receive_webhook(provider: str, request: Request) -> JSONResponse:
    if not _PROVIDER_PATTERN.fullmatch(provider):
        raise HTTPException(status_code=404, detail="unknown provider")

    settings = request.app.state.settings
    try:
        raw_body, payload = await read_json_body(request, settings.payload_limit_bytes)
    except HTTPException:
        METRICS.increment("webhook_rejected_validation_total")
        raise

    delivery_id = request.headers.get("x-delivery-id", "").strip()
    if not delivery_id or len(delivery_id) > 256 or any(ord(char) < 32 for char in delivery_id):
        METRICS.increment("webhook_rejected_validation_total")
        raise HTTPException(status_code=400, detail="valid X-Delivery-ID header is required")

    signature = request.headers.get("x-pulsesync-signature")
    if not verify_hmac_signature(raw_body, signature, settings.webhook_secret):
        METRICS.increment("webhook_rejected_signature_total")
        logger.warning("webhook signature rejected", extra={"provider": provider})
        raise HTTPException(status_code=401, detail="invalid webhook signature")

    safe_headers = {
        name: request.headers[name]
        for name in ("content-type", "user-agent", "x-delivery-id")
        if name in request.headers
    }
    digest = hashlib.sha256(raw_body).hexdigest()
    repository: WebhookRepository = request.app.state.webhook_repository
    try:
        acceptance = await repository.accept(
            provider=provider,
            delivery_id=delivery_id,
            payload_sha256=digest,
            raw_payload=payload,
            safe_headers=safe_headers,
            max_attempts=settings.max_attempts,
        )
    except WebhookPayloadConflict as error:
        METRICS.increment("webhook_delivery_conflict_total")
        raise HTTPException(
            status_code=409, detail="delivery ID was previously used for another payload"
        ) from error

    METRICS.increment("webhook_received_total")
    if acceptance.duplicate:
        METRICS.increment("webhook_duplicate_total")
        return JSONResponse(
            status_code=202,
            content={"accepted": True, "duplicate": True, "receipt_id": acceptance.receipt_id},
        )

    if acceptance.job is None:
        raise RuntimeError("new webhook acceptance did not create an ingestion job")
    logger.info(
        "webhook accepted",
        extra={"provider": provider, "ingestion_id": acceptance.job.id},
    )
    return JSONResponse(
        status_code=202,
        content={
            "accepted": True,
            "duplicate": False,
            "receipt_id": acceptance.receipt_id,
            "job_id": acceptance.job.id,
        },
    )
