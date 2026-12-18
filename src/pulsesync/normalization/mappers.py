import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from ..domain.models import UnifiedEvent


class NormalizationError(ValueError):
    """An upstream record cannot be safely mapped to the canonical event shape."""


def canonical_digest(payload: dict[str, Any]) -> str:
    serialized = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise NormalizationError("event timestamp must be an ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise NormalizationError("event timestamp is not valid ISO-8601") from error
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def normalize_record(provider: str, record: dict[str, Any]) -> UnifiedEvent:
    if not provider or not provider.strip():
        raise NormalizationError("provider must not be empty")
    if not isinstance(record, dict):
        raise NormalizationError("record must be a JSON object")

    event_type = record.get("event_type", record.get("type"))
    if not isinstance(event_type, str) or not event_type.strip():
        raise NormalizationError("event_type or type is required")

    entity = record.get("entity")
    entity = entity if isinstance(entity, dict) else {}
    data = record.get("data", record.get("payload", record))
    data = data if isinstance(data, dict) else None
    entity_type = record.get("entity_type", entity.get("type"))
    if entity_type is None and "." in event_type:
        entity_type = event_type.split(".", maxsplit=1)[0]
    if not isinstance(entity_type, str) or not entity_type.strip():
        raise NormalizationError("entity_type is required")

    entity_id = entity.get("id", record.get("entity_id"))
    if entity_id is None and data is not None:
        entity_id = data.get("id")
    if entity_id is None:
        entity_id = record.get("id")
    if not isinstance(entity_id, (str, int)) or not str(entity_id).strip():
        raise NormalizationError("entity ID is required")

    source_event_id = record.get("event_id")
    if source_event_id is None:
        source_event_id = record.get("delivery_id")
    if source_event_id is None:
        source_event_id = record.get("source_event_id")
    if source_event_id is not None and not isinstance(source_event_id, (str, int)):
        raise NormalizationError("event ID must be a string or integer")

    timestamp = record.get("source_updated_at", record.get("updated_at", record.get("occurred_at")))
    payload = data if data is not None else record
    key = (
        f"event:{provider}:{source_event_id}"
        if source_event_id is not None
        else f"digest:{provider}:{canonical_digest(record)}"
    )
    return UnifiedEvent(
        provider=provider,
        idempotency_key=key,
        event_type=event_type.strip(),
        entity_type=entity_type.strip(),
        entity_id=str(entity_id),
        payload=payload,
        source_event_id=str(source_event_id) if source_event_id is not None else None,
        source_updated_at=_timestamp(timestamp),
    )


def normalize_webhook(provider: str, payload: dict[str, Any]) -> UnifiedEvent:
    return normalize_record(provider, payload)


def normalize_rest_record(connector_key: str, record: dict[str, Any]) -> UnifiedEvent:
    return normalize_record(connector_key, record)
