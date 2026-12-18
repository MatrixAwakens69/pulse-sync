from typing import Any

from ..domain.models import UnifiedEvent
from ..normalization.mappers import normalize_webhook


class WebhookEventStreamConnector:
    """Normalize webhook-style event-stream deliveries without transport coupling."""

    def __init__(self, provider: str) -> None:
        if not provider.strip():
            raise ValueError("provider must not be empty")
        self.key = provider

    def normalize(self, payload: dict[str, Any]) -> UnifiedEvent:
        return normalize_webhook(self.key, payload)
