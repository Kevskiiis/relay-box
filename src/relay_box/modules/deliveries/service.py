"""Delivery inspection, replay rules, blocker derivation, and completion orchestration."""

import random
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from psycopg import AsyncConnection

from relay_box.core.security import decode_cursor, encode_cursor
from relay_box.infrastructure.database import Database, Row
from relay_box.modules.deliveries import repository
from relay_box.modules.deliveries.schemas import (
    BlockerReason,
    DeliveryAttemptPage,
    DeliveryCompletionResult,
    DeliveryError,
    DeliveryPage,
    DeliveryState,
    DeliveryView,
    ReplayResult,
)
from relay_box.modules.dispatcher import (
    enqueue_outbox_intent,
    release_outbox_entries,
)
from relay_box.modules.endpoints import get_endpoint_health_map


def compute_blocker(
    destination_revision: int,
    endpoint_revision: int | None,
    endpoint_status: str | None,
    circuit_open: bool,
) -> BlockerReason | None:
    if endpoint_revision is not None and endpoint_revision != destination_revision:
        return "destination_changed"
    if endpoint_status == "paused":
        return "paused"
    if circuit_open:
        return "circuit_open"
    return None


def compute_retry_delay_seconds(
    next_generation_attempt: int, base_seconds: float, max_seconds: float
) -> float:
    return random.uniform(0.5, 1.0) * min(
        max_seconds, base_seconds * (2 ** min(max(1, next_generation_attempt), 12))
    )


def _row_to_view(row: tuple[Any, ...], blocker: BlockerReason | None) -> DeliveryView:
    return DeliveryView(
        id=str(row[0]),
        event_id=str(row[1]),
        endpoint_id=str(row[2]),
        state=row[4],
        generation=int(row[5]),
        attempt_count=int(row[6]),
        generation_attempt_count=int(row[7]),
        next_attempt_at=row[8],
        last_outcome=row[9],
        created_at=row[10],
        updated_at=row[11],
        completed_at=row[12],
        blocker=blocker,
    )


async def settle_stale_destination_deliveries(
    database: Database, *, limit: int = 100
) -> int:
    """Settle unsent deliveries whose destination URL revision is obsolete."""
    if not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    settled = 0
    async with database.transaction() as connection:
        candidates = await repository.list_pending_endpoint_revisions(connection, limit)
        by_tenant: dict[str, set[str]] = {}
        for tenant_id, endpoint_id, _revision in candidates:
            by_tenant.setdefault(tenant_id, set()).add(endpoint_id)
        for tenant_id, endpoint_ids in by_tenant.items():
            health_map = await get_endpoint_health_map(
                connection, tenant_id, sorted(endpoint_ids)
            )
            for endpoint_id, health in health_map.items():
                if settled >= limit:
                    return settled
                settled += await repository.settle_destination_changed_for_endpoint(
                    connection,
                    tenant_id,
                    endpoint_id,
                    health.destination_revision,
                    limit=limit - settled,
                )
    return settled


async def release_waiting_deliveries_for_endpoint(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    current_revision: int,
    *,
    limit: int = 100,
) -> int:
    """Re-release unpublished outbox intents for active deliveries on endpoint resume."""
    if not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    targets = await repository.find_waiting_deliveries_for_endpoint(
        connection, tenant_id, endpoint_id, current_revision, limit
    )
    return await release_outbox_entries(connection, tenant_id, targets)


async def complete_delivery_attempt(
    connection: AsyncConnection[Row],
    delivery_id: UUID,
    generation: int,
    token: UUID,
    *,
    outcome_kind: Literal["success", "retry", "permanent"],
    http_status: int | None,
    latency_ms: int | None,
    response_snippet: bytes,
    max_attempts: int,
    retry_base_seconds: float = 2.0,
    retry_max_seconds: float = 3600.0,
) -> DeliveryCompletionResult:
    """Commit attempt record, delivery transition, and retry outbox intent under lease fence."""
    locked = await repository.lock_claimed_delivery(
        connection, delivery_id, generation, token
    )
    if locked is None:
        return DeliveryCompletionResult(committed=False)
    tenant_id, endpoint_id, lifetime_attempts, generation_attempts = locked
    next_generation_attempt = generation_attempts + 1
    should_retry = outcome_kind == "retry" and next_generation_attempt < max_attempts
    delay = (
        compute_retry_delay_seconds(
            next_generation_attempt, retry_base_seconds, retry_max_seconds
        )
        if should_retry
        else 0.0
    )
    new_state: DeliveryState = (
        "retrying"
        if should_retry
        else "delivered"
        if outcome_kind == "success"
        else "dead_letter"
    )
    next_generation = generation + (1 if should_retry else 0)
    available_at = await repository.record_attempt_and_update_delivery(
        connection,
        tenant_id,
        delivery_id,
        lifetime_attempts + 1,
        generation,
        outcome_kind,
        http_status,
        latency_ms,
        response_snippet,
        new_state,
        next_generation,
        delay,
        should_retry,
    )
    if should_retry:
        await enqueue_outbox_intent(
            connection,
            tenant_id,
            delivery_id,
            next_generation,
            available_at=available_at,
        )
    return DeliveryCompletionResult(
        committed=True,
        tenant_id=tenant_id,
        endpoint_id=endpoint_id,
        retried=should_retry,
        new_state=new_state,
    )


class DeliveryService:
    def __init__(self, database: Database, cursor_key: bytes) -> None:
        if len(cursor_key) < 32:
            raise ValueError("cursor key must be at least 32 bytes")
        self.database = database
        self.cursor_key = cursor_key

    def _encode_cursor(self, binding: list[Any], position: list[Any]) -> str:
        return encode_cursor(self.cursor_key, binding, position)

    def _decode_cursor(self, token: str, binding: list[Any]) -> list[Any]:
        try:
            return decode_cursor(self.cursor_key, token, binding)
        except ValueError:
            raise DeliveryError(400) from None

    async def list_deliveries(
        self,
        tenant: str,
        state: str | None,
        event_id: str | None,
        endpoint_id: str | None,
        limit: int,
        cursor: str | None,
    ) -> DeliveryPage:
        binding = [
            "v1/deliveries",
            tenant,
            state,
            event_id,
            endpoint_id,
            "created_at,id",
        ]
        position = self._decode_cursor(cursor, binding) if cursor else None
        if position is not None:
            try:
                if len(position) != 2:
                    raise ValueError
                datetime.fromisoformat(position[0])
                UUID(position[1])
            except (ValueError, TypeError):
                raise DeliveryError(400) from None
        async with self.database.transaction() as connection:
            rows = await repository.list_deliveries_rows(
                connection, tenant, state, event_id, endpoint_id, position, limit
            )
            page_rows = rows[:limit]
            health_map = await get_endpoint_health_map(
                connection, tenant, [str(row[2]) for row in page_rows]
            )
        items = [
            _row_to_view(
                row,
                compute_blocker(
                    int(row[3]),
                    health.destination_revision if health else None,
                    health.status if health else None,
                    health.circuit_open if health else False,
                ),
            )
            for row in page_rows
            for health in (health_map.get(str(row[2])),)
        ]
        next_cursor = (
            self._encode_cursor(
                binding, [items[-1].created_at.isoformat(), items[-1].id]
            )
            if len(rows) > limit
            else None
        )
        return DeliveryPage(items=items, next_cursor=next_cursor)

    async def get(self, tenant: str, delivery_id: str) -> DeliveryView:
        async with self.database.transaction() as connection:
            row = await repository.find_delivery_row(connection, tenant, delivery_id)
            if row is None:
                raise DeliveryError(404)
            health_map = await get_endpoint_health_map(
                connection, tenant, [str(row[2])]
            )
        health = health_map.get(str(row[2]))
        blocker = compute_blocker(
            int(row[3]),
            health.destination_revision if health else None,
            health.status if health else None,
            health.circuit_open if health else False,
        )
        return _row_to_view(row, blocker)

    async def attempts(
        self, tenant: str, delivery_id: str, limit: int, cursor: str | None
    ) -> DeliveryAttemptPage:
        binding = ["v1/deliveries/attempts", tenant, delivery_id, "attempt_number"]
        position = self._decode_cursor(cursor, binding) if cursor else [0]
        if len(position) != 1 or type(position[0]) is not int or position[0] < 0:
            raise DeliveryError(400)
        async with self.database.transaction() as connection:
            if not await repository.delivery_exists(connection, tenant, delivery_id):
                raise DeliveryError(404)
            rows = await repository.list_attempt_views(
                connection, tenant, delivery_id, position[0], limit
            )
        items = rows[:limit]
        next_cursor = (
            self._encode_cursor(binding, [items[-1].attempt_number])
            if len(rows) > limit
            else None
        )
        return DeliveryAttemptPage(items=items, next_cursor=next_cursor)

    async def replay(
        self, tenant: str, actor: str, delivery_id: str, operation_key: str
    ) -> ReplayResult:
        """Idempotently replay a dead-lettered delivery onto its original approved destination."""
        async with self.database.transaction() as connection:
            await repository.acquire_replay_lock(
                connection, tenant, delivery_id, operation_key
            )
            delivery = await repository.lock_delivery_for_replay(
                connection, tenant, delivery_id
            )
            if delivery is None:
                raise DeliveryError(404)
            existing_generation = await repository.find_replay_key(
                connection, tenant, delivery_id, operation_key
            )
            if existing_generation is not None:
                return ReplayResult(
                    delivery_id=delivery[0],
                    generation=existing_generation,
                    created=False,
                )
            d_id, endpoint_id, dest_rev, state, current_gen, last_outcome = delivery
            if state != "dead_letter" or last_outcome == "destination_changed":
                raise DeliveryError(409)
            health_map = await get_endpoint_health_map(
                connection, tenant, [endpoint_id], for_update=True
            )
            health = health_map.get(endpoint_id)
            if (
                health is None
                or health.status != "active"
                or health.circuit_open
                or health.destination_revision != dest_rev
            ):
                raise DeliveryError(409)
            new_generation = current_gen + 1
            await repository.apply_delivery_replay(
                connection, tenant, delivery_id, actor, operation_key, new_generation
            )
            await enqueue_outbox_intent(connection, tenant, delivery_id, new_generation)
            return ReplayResult(
                delivery_id=d_id, generation=new_generation, created=True
            )
