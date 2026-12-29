"""Fenced PostgreSQL delivery claims and transactional outcomes across module interfaces."""

import json
from datetime import UTC, datetime
from uuid import uuid4

from relay_box.core.security import SecretCipher
from relay_box.infrastructure.database import Database
from relay_box.infrastructure.stream_queue import StreamJob
from relay_box.modules.deliveries import (
    assign_delivery_lease,
    complete_delivery_attempt,
    count_active_claims_for_fairness,
    lock_delivery_for_worker,
    renew_delivery_lease,
    settle_destination_changed_delivery,
)
from relay_box.modules.dispatcher import reschedule_outbox_entry
from relay_box.modules.endpoints import (
    get_endpoint_for_delivery_claim,
    record_endpoint_delivery_outcome,
)
from relay_box.modules.events import get_event_for_delivery
from relay_box.worker.processor import ClaimStatus, DeliveryClaim, Outcome


class PostgresDeliveries:
    def __init__(
        self,
        database: Database,
        cipher: SecretCipher,
        lease_seconds: int = 60,
        max_attempts: int = 5,
        *,
        retry_base_seconds: float = 2.0,
        retry_max_seconds: float = 3600.0,
        circuit_failure_threshold: int = 5,
        circuit_cooldown_seconds: int = 300,
        per_tenant_concurrency: int = 4,
        per_destination_concurrency: int = 2,
    ) -> None:
        if lease_seconds <= 10 or max_attempts < 1:
            raise ValueError("invalid delivery limits")
        if retry_base_seconds <= 0 or retry_max_seconds < retry_base_seconds:
            raise ValueError("invalid retry backoff bounds")
        if circuit_failure_threshold < 1 or circuit_cooldown_seconds < 1:
            raise ValueError("invalid circuit breaker bounds")
        if per_tenant_concurrency < 1 or per_destination_concurrency < 1:
            raise ValueError("invalid fairness limits")
        self.database = database
        self.cipher = cipher
        self.lease_seconds = lease_seconds
        self.max_attempts = max_attempts
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds
        self.circuit_failure_threshold = circuit_failure_threshold
        self.circuit_cooldown_seconds = circuit_cooldown_seconds
        self.per_tenant_concurrency = per_tenant_concurrency
        self.per_destination_concurrency = per_destination_concurrency

    async def claim(self, job: StreamJob) -> tuple[ClaimStatus, DeliveryClaim | None]:
        """Acquire a fenced delivery lease, coordinating deliveries, endpoints, and events."""
        async with self.database.transaction() as connection:
            # Consistent lock order: deliveries -> endpoints.
            delivery = await lock_delivery_for_worker(connection, job.delivery_id)
            if (
                delivery is None
                or delivery.generation != job.generation
                or delivery.state not in ("pending", "retrying")
            ):
                return "stale", None
            if delivery.has_active_claim:
                return "busy", None
            if not delivery.is_due:
                remaining = max(
                    1.0,
                    (delivery.next_attempt_at - datetime.now(UTC)).total_seconds(),
                )
                await reschedule_outbox_entry(
                    connection,
                    delivery.tenant_id,
                    delivery.delivery_id,
                    delivery.generation,
                    delay_seconds=remaining,
                )
                return "deferred", None
            endpoint = await get_endpoint_for_delivery_claim(
                connection,
                delivery.tenant_id,
                delivery.endpoint_id,
                self.cipher,
                circuit_cooldown_seconds=self.circuit_cooldown_seconds,
            )
            if endpoint is None:
                return "stale", None
            if endpoint.destination_revision != delivery.destination_revision:
                await settle_destination_changed_delivery(
                    connection,
                    delivery.tenant_id,
                    delivery.delivery_id,
                    delivery.generation,
                )
                return "destination_changed", None
            if endpoint.status != "active" or endpoint.circuit_open:
                return "deferred", None
            tenant_inflight, endpoint_inflight = await count_active_claims_for_fairness(
                connection, delivery.tenant_id, delivery.endpoint_id
            )
            if (
                tenant_inflight >= self.per_tenant_concurrency
                or endpoint_inflight >= self.per_destination_concurrency
            ):
                return "busy", None
            event = await get_event_for_delivery(
                connection, delivery.tenant_id, delivery.event_id
            )
            if event is None:
                return "stale", None
            body = json.dumps(
                {"id": event.event_id, "type": event.event_type, "data": event.payload},
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            token = uuid4()
            await assign_delivery_lease(
                connection,
                delivery.tenant_id,
                delivery.delivery_id,
                delivery.generation,
                token,
                self.lease_seconds,
            )
            return "claimed", DeliveryClaim(
                delivery_id=delivery.delivery_id,
                generation=delivery.generation,
                token=token,
                destination=delivery.destination_url,
                body=body,
                secret=endpoint.secret,
                previous_secret=endpoint.previous_secret,
                grace_until=endpoint.grace_until,
                tenant_id=delivery.tenant_id,
                endpoint_id=delivery.endpoint_id,
            )

    async def renew(self, claim: DeliveryClaim) -> bool:
        """Extend the active fenced lease before expiry."""
        async with self.database.transaction() as connection:
            return await renew_delivery_lease(
                connection,
                claim.delivery_id,
                claim.generation,
                claim.token,
                self.lease_seconds,
            )

    async def complete(self, claim: DeliveryClaim, outcome: Outcome) -> bool:
        """Persist attempt, update delivery and circuit state, and enqueue retry intent."""
        async with self.database.transaction() as connection:
            result = await complete_delivery_attempt(
                connection,
                claim.delivery_id,
                claim.generation,
                claim.token,
                outcome_kind=outcome.kind,
                http_status=outcome.status,
                latency_ms=outcome.latency_ms,
                response_snippet=outcome.snippet,
                max_attempts=self.max_attempts,
                retry_base_seconds=self.retry_base_seconds,
                retry_max_seconds=self.retry_max_seconds,
            )
            if not result.committed:
                return False
            if result.tenant_id is not None and result.endpoint_id is not None:
                await record_endpoint_delivery_outcome(
                    connection,
                    result.tenant_id,
                    result.endpoint_id,
                    succeeded=outcome.kind == "success",
                    counts_toward_circuit=outcome.kind == "retry",
                    failure_threshold=self.circuit_failure_threshold,
                )
            return True
