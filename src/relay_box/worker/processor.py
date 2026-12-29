"""Process one stream message using a fenced, transactional delivery store."""

import asyncio
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from time import monotonic
from typing import Literal, Protocol
from uuid import UUID

import httpx
import structlog

from relay_box.core.validation import MAX_RESPONSE_SNIPPET_BYTES
from relay_box.infrastructure.stream_queue import DeliveryStream, StreamJob
from relay_box.observability.telemetry import Telemetry
from relay_box.worker.transport import DestinationDenied, OutboundHTTPS

logger = structlog.get_logger()

ClaimStatus = Literal["claimed", "stale", "busy", "deferred", "destination_changed"]


@dataclass(frozen=True, slots=True)
class DeliveryClaim:
    delivery_id: UUID
    generation: int
    token: UUID
    destination: str
    body: bytes
    secret: bytes
    previous_secret: bytes | None = None
    grace_until: datetime | None = None
    tenant_id: str | None = None
    endpoint_id: str | None = None


@dataclass(frozen=True, slots=True)
class Outcome:
    kind: Literal["success", "retry", "permanent"]
    status: int | None = None
    snippet: bytes = b""
    latency_ms: int | None = None


class DeliveryStore(Protocol):
    async def claim(self, job: StreamJob) -> tuple[ClaimStatus, DeliveryClaim | None]:
        """Fence by delivery and generation; stale/destination_changed may be acknowledged."""
        ...

    async def renew(self, claim: DeliveryClaim) -> bool:
        """Extend an active delivery lease; return False if ownership was lost."""
        ...

    async def complete(self, claim: DeliveryClaim, outcome: Outcome) -> bool:
        """Commit attempt and state, including retry outbox intent, under the lease fence."""
        ...


class DeliveryWorker:
    def __init__(
        self,
        store: DeliveryStore,
        stream: DeliveryStream,
        transport: OutboundHTTPS,
        *,
        telemetry: Telemetry | None = None,
        lease_renew_seconds: float = 20.0,
        max_lease_seconds: float = 300.0,
    ) -> None:
        self.store = store
        self.stream = stream
        self.transport = transport
        self.telemetry = telemetry
        self.lease_renew_seconds = lease_renew_seconds
        self.max_lease_seconds = max_lease_seconds

    async def _renew_loop(self, claim: DeliveryClaim, started: float) -> None:
        while (
            monotonic() - started
        ) + self.lease_renew_seconds <= self.max_lease_seconds:
            await asyncio.sleep(self.lease_renew_seconds)
            if not await self.store.renew(claim):
                logger.warning(
                    "delivery_lease_lost",
                    delivery_id=str(claim.delivery_id),
                    generation=claim.generation,
                )
                return

    async def process(self, job: StreamJob) -> None:
        state, claim = await self.store.claim(job)
        if state in ("stale", "destination_changed", "deferred"):
            if state == "destination_changed" and self.telemetry is not None:
                self.telemetry.delivery_attempts.labels("destination_changed").inc()
            await self.stream.acknowledge(job.message_id)
            return
        if state == "busy":
            return
        if (
            claim is None
            or claim.delivery_id != job.delivery_id
            or claim.generation != job.generation
        ):
            raise ValueError("invalid delivery claim")

        if self.telemetry is not None:
            self.telemetry.delivery_inflight.inc()
        started = monotonic()
        renew_task = asyncio.create_task(self._renew_loop(claim, started))
        try:
            try:
                response = await self.transport.send(
                    claim.destination,
                    claim.body,
                    claim.secret,
                    str(claim.delivery_id),
                    previous=claim.previous_secret,
                    grace_until=claim.grace_until,
                )
            except DestinationDenied:
                latency_ms = max(0, int((monotonic() - started) * 1000))
                outcome = Outcome("permanent", latency_ms=latency_ms)
            except (httpx.HTTPError, OSError, TimeoutError):
                latency_ms = max(0, int((monotonic() - started) * 1000))
                outcome = Outcome("retry", latency_ms=latency_ms)
            else:
                latency_ms = max(0, int((monotonic() - started) * 1000))
                status = response.status
                kind: Literal["success", "retry", "permanent"] = (
                    "success"
                    if 200 <= status < 300
                    else "retry"
                    if status in (408, 429) or 500 <= status < 600
                    else "permanent"
                )
                outcome = Outcome(
                    kind,
                    status,
                    response.snippet[:MAX_RESPONSE_SNIPPET_BYTES],
                    latency_ms=latency_ms,
                )
        finally:
            renew_task.cancel()
            with suppress(asyncio.CancelledError):
                await renew_task
            if self.telemetry is not None:
                self.telemetry.delivery_inflight.dec()

        committed = await self.store.complete(claim, outcome)
        if self.telemetry is not None:
            label = outcome.kind if committed else "stale"
            self.telemetry.delivery_attempts.labels(label).inc()
            if outcome.latency_ms is not None:
                self.telemetry.delivery_latency.observe(outcome.latency_ms / 1000.0)
        logger.info(
            "delivery_processed",
            delivery_id=str(claim.delivery_id),
            generation=claim.generation,
            outcome=outcome.kind if committed else "stale",
            http_status=outcome.status,
            latency_ms=outcome.latency_ms,
        )
        if committed:
            await self.stream.acknowledge(job.message_id)
