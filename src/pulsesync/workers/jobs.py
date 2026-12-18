import asyncio
import logging
import os
import socket
from dataclasses import replace
from uuid import uuid4

import asyncpg

from ..domain.models import UnifiedEvent
from ..normalization.mappers import (
    NormalizationError,
    normalize_rest_record,
    normalize_webhook,
)
from ..observability.metrics import METRICS
from ..persistence.repositories import (
    EventRepository,
    JobClaim,
    JobRepository,
    LeaseLost,
)
from ..resilience.backoff import exponential_backoff

logger = logging.getLogger(__name__)


class JobWorker:
    """Poll durable ingestion jobs and process them with leased, idempotent claims."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        claim_size: int,
        lease_seconds: int,
        poll_interval_seconds: float = 0.25,
    ) -> None:
        self.jobs = JobRepository(pool)
        self.events = EventRepository(pool)
        self.claim_size = claim_size
        self.lease_seconds = lease_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{uuid4()}"

    async def run(self, shutdown: asyncio.Event) -> None:
        logger.info("ingestion worker started", extra={"worker_id": self.owner})
        while not shutdown.is_set():
            try:
                claims = await self.jobs.claim_batch(
                    self.owner, limit=self.claim_size, lease_seconds=self.lease_seconds
                )
                if claims:
                    results = await asyncio.gather(
                        *(self._process(claim) for claim in claims), return_exceptions=True
                    )
                    for result in results:
                        if isinstance(result, Exception):
                            logger.error("job task failed outside its handler", exc_info=result)
                            METRICS.increment("worker_unhandled_job_failures_total")
                    continue
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("ingestion worker poll failed")
                METRICS.increment("worker_poll_failures_total")
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=self.poll_interval_seconds)
            except TimeoutError:
                pass
        logger.info("ingestion worker stopped", extra={"worker_id": self.owner})

    async def _process(self, claim: JobClaim) -> None:
        try:
            await self.jobs.mark_processing(claim.id, self.owner)
            event = self._normalize(claim)
            event = replace(event, job_id=claim.id)
            await self.events.persist_and_complete_job(event, claim.id, self.owner)
            METRICS.increment("worker_jobs_succeeded_total")
        except asyncio.CancelledError:
            raise
        except LeaseLost:
            METRICS.increment("worker_lease_lost_total")
            logger.info("worker lost job lease", extra={"job_id": claim.id})
        except Exception as error:  # noqa: BLE001 - unexpected failures need durable retry/DLQ handling
            retryable = not isinstance(error, NormalizationError) and bool(
                getattr(error, "retryable", True)
            )
            failure_code = str(getattr(error, "failure_code", "JOB_PROCESSING_FAILED"))
            reason = (
                str(error)[:1000]
                if isinstance(error, NormalizationError)
                else "job processing failed; inspect service logs using the job ID"
            )
            try:
                state = await self.jobs.fail(
                    claim.id,
                    self.owner,
                    failure_code=failure_code,
                    reason=reason,
                    retryable=retryable,
                    retry_delay_seconds=exponential_backoff(claim.attempts),
                )
            except LeaseLost:
                METRICS.increment("worker_lease_lost_total")
                return
            if state.value == "RETRY_WAIT":
                METRICS.increment("worker_jobs_retried_total")
            else:
                METRICS.increment("worker_jobs_dlq_total")

    @staticmethod
    def _normalize(claim: JobClaim) -> UnifiedEvent:
        if claim.source_kind == "REST_POLL":
            return normalize_rest_record(claim.provider, claim.raw_payload)
        if claim.source_kind in {"WEBHOOK", "EVENT_STREAM"}:
            return normalize_webhook(claim.provider, claim.raw_payload)
        raise NormalizationError("unsupported ingestion source kind")
