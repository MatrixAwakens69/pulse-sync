from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class ConnectorPage:
    items: tuple[dict[str, Any], ...]
    next_cursor: str | None
    resume_cursor: str | None = None


class Connector(Protocol):
    key: str

    async def fetch_page(self, cursor: str | None) -> ConnectorPage: ...


class ConnectorError(Exception):
    failure_code = "CONNECTOR_ERROR"
    retryable = True


class ConnectorValidationError(ConnectorError):
    failure_code = "UPSTREAM_SCHEMA_INVALID"
    retryable = False


class ConnectorHTTPError(ConnectorError):
    def __init__(self, status_code: int, retry_after: str | None = None) -> None:
        self.status_code = status_code
        self.retry_after = retry_after
        self.failure_code = f"UPSTREAM_HTTP_{status_code}"
        self.retryable = status_code == 429 or status_code >= 500
        super().__init__(f"upstream returned HTTP {status_code}")


class ConnectorTimeoutError(ConnectorError):
    failure_code = "UPSTREAM_TIMEOUT"


class ConnectorTransportError(ConnectorError):
    failure_code = "UPSTREAM_TRANSPORT_ERROR"
