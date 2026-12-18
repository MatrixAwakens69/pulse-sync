import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    redis_url: str
    webhook_secret: str
    mock_rest_base_url: str = "http://mock-upstream:9000"
    payload_limit_bytes: int = 1_048_576
    job_claims: int = 10
    job_lease_seconds: int = 30
    sync_lease_seconds: int = 120
    max_attempts: int = 8
    connect_timeout_seconds: float = 3.0
    read_timeout_seconds: float = 15.0
    total_timeout_seconds: float = 20.0
    shutdown_timeout_seconds: float = 20.0

    @classmethod
    def from_env(cls) -> "Settings":
        database_url = os.getenv("DATABASE_URL")
        redis_url = os.getenv("REDIS_URL")
        webhook_secret = os.getenv("WEBHOOK_SECRET")
        if not database_url:
            raise RuntimeError("DATABASE_URL is required")
        if not redis_url:
            raise RuntimeError("REDIS_URL is required")
        if not webhook_secret:
            raise RuntimeError("WEBHOOK_SECRET is required")
        payload_limit = int(os.getenv("PAYLOAD_LIMIT_BYTES", "1048576"))
        if payload_limit < 1024 or payload_limit > 16_777_216:
            raise RuntimeError("PAYLOAD_LIMIT_BYTES must be between 1024 and 16777216")
        return cls(
            database_url=database_url,
            redis_url=redis_url,
            webhook_secret=webhook_secret,
            mock_rest_base_url=os.getenv("MOCK_REST_BASE_URL", "http://mock-upstream:9000"),
            payload_limit_bytes=payload_limit,
            job_claims=int(os.getenv("JOB_CLAIMS", "10")),
            job_lease_seconds=int(os.getenv("JOB_LEASE_SECONDS", "30")),
            sync_lease_seconds=int(os.getenv("SYNC_LEASE_SECONDS", "120")),
            max_attempts=int(os.getenv("MAX_ATTEMPTS", "8")),
            connect_timeout_seconds=float(os.getenv("CONNECT_TIMEOUT_SECONDS", "3")),
            read_timeout_seconds=float(os.getenv("READ_TIMEOUT_SECONDS", "15")),
            total_timeout_seconds=float(os.getenv("TOTAL_TIMEOUT_SECONDS", "20")),
            shutdown_timeout_seconds=float(os.getenv("SHUTDOWN_TIMEOUT_SECONDS", "20")),
        )
