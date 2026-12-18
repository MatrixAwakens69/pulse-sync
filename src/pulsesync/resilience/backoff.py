import random
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import cast


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Return Retry-After seconds for delta-seconds or HTTP-date header values."""
    if value is None:
        return None
    candidate = value.strip()
    if not candidate:
        return None
    try:
        delay = float(candidate)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(candidate)
        except (TypeError, ValueError, OverflowError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        current = now or datetime.now(UTC)
        if current.tzinfo is None:
            current = current.replace(tzinfo=UTC)
        delay = (retry_at - current).total_seconds()
    if delay < 0:
        return 0.0
    return delay


def exponential_backoff(
    attempt: int,
    *,
    base_seconds: float = 0.5,
    max_seconds: float = 60.0,
    random_value: Callable[[], float] = random.random,
) -> float:
    """Full-jitter exponential delay in [0, min(cap, base * 2 ** (attempt - 1))]."""
    if attempt < 1:
        raise ValueError("attempt must be one-based and at least one")
    if base_seconds <= 0 or max_seconds <= 0:
        raise ValueError("backoff limits must be positive")
    upper = min(max_seconds, base_seconds * (2 ** min(attempt - 1, 60)))
    sampled: float = float(random_value())
    if sampled < 0.0:
        sampled = 0.0
    elif sampled > 1.0:
        sampled = 1.0
    return cast(float, sampled * upper)
