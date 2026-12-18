from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class UnifiedEvent:
    provider: str
    idempotency_key: str
    event_type: str
    entity_type: str
    entity_id: str
    payload: dict[str, Any]
    source_event_id: str | None = None
    source_updated_at: datetime | None = None
    job_id: str | None = None
    observed_at: datetime = field(default_factory=utc_now)


@dataclass(frozen=True, slots=True)
class EnqueuedJob:
    id: str
    idempotency_key: str
    provider: str
    source_kind: str
    status: str
    attempts: int
    created_at: datetime
