import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    redis_url: str
    webhook_secret: str
    operations_token: str | None = None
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
        job_claims = int(os.getenv("JOB_CLAIMS", "10"))
        job_lease_seconds = int(os.getenv("JOB_LEASE_SECONDS", "30"))
        sync_lease_seconds = int(os.getenv("SYNC_LEASE_SECONDS", "120"))
        max_attempts = int(os.getenv("MAX_ATTEMPTS", "8"))
        timeouts = {
            "CONNECT_TIMEOUT_SECONDS": float(os.getenv("CONNECT_TIMEOUT_SECONDS", "3")),
            "READ_TIMEOUT_SECONDS": float(os.getenv("READ_TIMEOUT_SECONDS", "15")),
            "TOTAL_TIMEOUT_SECONDS": float(os.getenv("TOTAL_TIMEOUT_SECONDS", "20")),
            "SHUTDOWN_TIMEOUT_SECONDS": float(os.getenv("SHUTDOWN_TIMEOUT_SECONDS", "20")),
        }
        if job_claims < 1 or job_lease_seconds < 1 or sync_lease_seconds < 1:
            raise RuntimeError("job claims and lease durations must be positive")
        if max_attempts < 1:
            raise RuntimeError("MAX_ATTEMPTS must be at least one")
        if any(value <= 0 for value in timeouts.values()):
            raise RuntimeError("timeout settings must be positive")
        operations_token = os.getenv("OPERATIONS_TOKEN", "").strip() or None
        return cls(
            database_url=database_url,
            redis_url=redis_url,
            webhook_secret=webhook_secret,
            operations_token=operations_token,
            mock_rest_base_url=os.getenv("MOCK_REST_BASE_URL", "http://mock-upstream:9000"),
            payload_limit_bytes=payload_limit,
            job_claims=job_claims,
            job_lease_seconds=job_lease_seconds,
            sync_lease_seconds=sync_lease_seconds,
            max_attempts=max_attempts,
            connect_timeout_seconds=timeouts["CONNECT_TIMEOUT_SECONDS"],
            read_timeout_seconds=timeouts["READ_TIMEOUT_SECONDS"],
            total_timeout_seconds=timeouts["TOTAL_TIMEOUT_SECONDS"],
            shutdown_timeout_seconds=timeouts["SHUTDOWN_TIMEOUT_SECONDS"],
        )
