import asyncio
import json
import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import httpx

from .base import (
    ConnectorHTTPError,
    ConnectorPage,
    ConnectorTimeoutError,
    ConnectorTransportError,
    ConnectorValidationError,
)


@dataclass(frozen=True, slots=True)
class RestConnectorConfig:
    key: str
    base_url: str
    path: str = "/records"
    page_size: int = 100
    timeout_connect: float = 3.0
    timeout_read: float = 15.0
    timeout_write: float = 5.0
    timeout_pool: float = 3.0
    timeout_total: float = 20.0
    response_limit_bytes: int = 4_194_304
    auth_token_env: str | None = None

    def __post_init__(self) -> None:
        parsed = urlparse(self.base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("connector base_url must be an absolute HTTP(S) URL")
        if parsed.username or parsed.password:
            raise ValueError("credentials must not be embedded in connector base_url")
        if not self.path.startswith("/") or ".." in self.path.split("/"):
            raise ValueError("connector path must be an absolute path without traversal segments")
        if self.page_size < 1 or self.page_size > 1000:
            raise ValueError("page_size must be between 1 and 1000")
        if (
            min(
                self.timeout_connect,
                self.timeout_read,
                self.timeout_write,
                self.timeout_pool,
                self.timeout_total,
            )
            <= 0
        ):
            raise ValueError("all HTTP timeouts must be positive")
        if self.response_limit_bytes < 1024:
            raise ValueError("response_limit_bytes must be at least 1024")


class RestConnector:
    def __init__(
        self,
        config: RestConnectorConfig,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.config = config
        self.key = config.key
        self._owns_client = client is None
        headers: dict[str, str] = {}
        if config.auth_token_env:
            token = os.getenv(config.auth_token_env)
            if not token:
                raise ValueError(
                    f"connector token environment variable {config.auth_token_env} is unset"
                )
            headers["Authorization"] = f"Bearer {token}"
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(
                connect=config.timeout_connect,
                read=config.timeout_read,
                write=config.timeout_write,
                pool=config.timeout_pool,
            ),
            follow_redirects=False,
            trust_env=False,
            headers=headers,
        )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def fetch_page(self, cursor: str | None) -> ConnectorPage:
        url = f"{self.config.base_url.rstrip('/')}{self.config.path}"
        params: dict[str, str | int] = {"limit": self.config.page_size}
        if cursor is not None:
            params["cursor"] = cursor
        try:
            async with asyncio.timeout(self.config.timeout_total):
                async with self._client.stream("GET", url, params=params) as response:
                    if response.status_code < 200 or response.status_code >= 300:
                        raise ConnectorHTTPError(
                            response.status_code, response.headers.get("Retry-After")
                        )
                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        if len(body) + len(chunk) > self.config.response_limit_bytes:
                            raise ConnectorValidationError(
                                "upstream response exceeds configured size limit"
                            )
                        body.extend(chunk)
        except httpx.TimeoutException as error:
            raise ConnectorTimeoutError("upstream request timed out") from error
        except TimeoutError as error:
            raise ConnectorTimeoutError("upstream request exceeded total timeout") from error
        except httpx.RequestError as error:
            raise ConnectorTransportError("upstream request failed") from error

        try:
            document = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ConnectorValidationError("upstream returned malformed JSON") from error
        if not isinstance(document, dict):
            raise ConnectorValidationError("upstream page must be a JSON object")
        items = document.get("items")
        next_cursor = document.get("next_cursor")
        resume_cursor = document.get("resume_cursor")
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            raise ConnectorValidationError("upstream items must be an array of objects")
        if next_cursor is not None and not isinstance(next_cursor, (str, int)):
            raise ConnectorValidationError(
                "upstream next_cursor must be a string, integer, or null"
            )
        if resume_cursor is not None and not isinstance(resume_cursor, (str, int)):
            raise ConnectorValidationError(
                "upstream resume_cursor must be a string, integer, or null"
            )
        cursor_text = str(next_cursor) if next_cursor is not None else None
        resume_text = str(resume_cursor) if resume_cursor is not None else None
        return ConnectorPage(tuple(items), cursor_text, resume_text)


def connector_config_from_mapping(key: str, values: dict[str, Any]) -> RestConnectorConfig:
    """Convert database JSON connector settings into a typed configuration."""
    try:
        return RestConnectorConfig(
            key=key,
            base_url=str(values["base_url"]),
            path=str(values.get("path", "/records")),
            page_size=int(values.get("page_size", 100)),
            timeout_connect=float(values.get("timeout_connect", 3.0)),
            timeout_read=float(values.get("timeout_read", 15.0)),
            timeout_write=float(values.get("timeout_write", 5.0)),
            timeout_pool=float(values.get("timeout_pool", 3.0)),
            timeout_total=float(values.get("timeout_total", 20.0)),
            response_limit_bytes=int(values.get("response_limit_bytes", 4_194_304)),
            auth_token_env=str(values["auth_token_env"]) if values.get("auth_token_env") else None,
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"invalid REST connector configuration for {key}") from error
