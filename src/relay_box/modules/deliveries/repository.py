"""SQL persistence for deliveries, attempts, replay keys, and delivery audit."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Literal
from uuid import UUID, uuid4

from psycopg import AsyncConnection

from relay_box.core.validation import MAX_RESPONSE_SNIPPET_BYTES
from relay_box.infrastructure.database import Database, Row
from relay_box.modules.deliveries.schemas import (
    DeliveryAttemptView,
    DeliveryClaimRow,
    DeliveryState,
)

DELIVERY_COLUMNS = (
    "id, event_id, endpoint_id, destination_revision, state, generation, "
    "attempt_count, generation_attempt_count, next_attempt_at, last_outcome, "
    "created_at, updated_at, completed_at"
)


async def count_active_backlog(connection: AsyncConnection[Row], tenant_id: str) -> int:
    cursor = await connection.execute(
        """
        SELECT count(*)
        FROM deliveries
        WHERE tenant_id = %s AND state IN ('pending', 'retrying')
        """,
        (tenant_id,),
    )
    row = await cursor.fetchone()
    return int(row[0]) if row is not None else 0


async def create_planned_delivery(
    connection: AsyncConnection[Row],
    tenant_id: str,
    event_id: str,
    endpoint_id: str,
    destination_url: str,
    destination_revision: int,
) -> str:
    delivery_id = str(uuid4())
    await connection.execute(
        """
        INSERT INTO deliveries (
            id, tenant_id, event_id, endpoint_id,
            destination_url, destination_revision
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (
            delivery_id,
            tenant_id,
            event_id,
            endpoint_id,
            destination_url,
            destination_revision,
        ),
    )
    return delivery_id


async def settle_destination_changed_for_endpoint(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    current_revision: int,
    *,
    limit: int = 100,
) -> int:
    """Settle unsent deliveries targeting an outdated URL revision in a bounded batch."""
    if not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    cursor = await connection.execute(
        """
        UPDATE deliveries
        SET state = 'dead_letter',
            last_outcome = 'destination_changed',
            claim_token = NULL,
            claim_expires_at = NULL,
            completed_at = now(),
            updated_at = now()
        WHERE id IN (
            SELECT id FROM deliveries
            WHERE tenant_id = %s
              AND endpoint_id = %s
              AND destination_revision <> %s
              AND state IN ('pending', 'retrying')
            ORDER BY created_at, id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        )
        """,
        (tenant_id, endpoint_id, current_revision, limit),
    )
    return cursor.rowcount


async def find_waiting_deliveries_for_endpoint(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    current_revision: int,
    limit: int,
) -> list[tuple[Any, int]]:
    cursor = await connection.execute(
        """
        SELECT id, generation
        FROM deliveries
        WHERE tenant_id = %s
          AND endpoint_id = %s
          AND destination_revision = %s
          AND state IN ('pending', 'retrying')
          AND (claim_expires_at IS NULL OR claim_expires_at <= now())
        ORDER BY next_attempt_at, id
        LIMIT %s
        """,
        (tenant_id, endpoint_id, current_revision, limit),
    )
    return [(row[0], int(row[1])) for row in await cursor.fetchall()]


async def get_eligible_outbox_deliveries(
    connection: AsyncConnection[Row],
    candidates: Sequence[tuple[UUID, int]],
    *,
    require_due: bool = False,
) -> set[tuple[UUID, int]]:
    if not candidates:
        return set()
    ids = [delivery_id for delivery_id, _ in candidates]
    due_clause = (
        " AND next_attempt_at <= now() "
        "AND (claim_expires_at IS NULL OR claim_expires_at <= now())"
        if require_due
        else ""
    )
    cursor = await connection.execute(
        f"""
        SELECT id, generation
        FROM deliveries
        WHERE id = ANY(%s::uuid[])
          AND state IN ('pending', 'retrying')
          {due_clause}
        """,
        (ids,),
    )
    active = {(row[0], int(row[1])) for row in await cursor.fetchall()}
    return {pair for pair in candidates if pair in active}


async def lock_delivery_for_worker(
    connection: AsyncConnection[Row], delivery_id: UUID
) -> DeliveryClaimRow | None:
    cursor = await connection.execute(
        """
        SELECT id, tenant_id, event_id, endpoint_id, generation, state,
               destination_url, destination_revision,
               (claim_expires_at IS NOT NULL AND claim_expires_at > now()),
               (next_attempt_at <= now()),
               next_attempt_at
        FROM deliveries
        WHERE id = %s
        FOR UPDATE
        """,
        (delivery_id,),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return DeliveryClaimRow(
        delivery_id=row[0],
        tenant_id=str(row[1]),
        event_id=str(row[2]),
        endpoint_id=str(row[3]),
        generation=int(row[4]),
        state=row[5],
        destination_url=str(row[6]),
        destination_revision=int(row[7]),
        has_active_claim=bool(row[8]),
        is_due=bool(row[9]),
        next_attempt_at=row[10],
    )


async def count_active_claims_for_fairness(
    connection: AsyncConnection[Row], tenant_id: str, endpoint_id: str
) -> tuple[int, int]:
    cursor = await connection.execute(
        """
        SELECT
            count(*),
            count(*) FILTER (WHERE endpoint_id = %s)
        FROM deliveries
        WHERE tenant_id = %s
          AND state IN ('pending', 'retrying')
          AND claim_expires_at IS NOT NULL
          AND claim_expires_at > now()
        """,
        (endpoint_id, tenant_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return 0, 0
    return int(row[0]), int(row[1])


async def assign_delivery_lease(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: UUID,
    generation: int,
    token: UUID,
    lease_seconds: int,
) -> None:
    await connection.execute(
        """
        UPDATE deliveries
        SET claim_token = %s,
            claim_expires_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE tenant_id = %s AND id = %s AND generation = %s
        """,
        (token, lease_seconds, tenant_id, delivery_id, generation),
    )


async def renew_delivery_lease(
    connection: AsyncConnection[Row],
    delivery_id: UUID,
    generation: int,
    token: UUID,
    lease_seconds: int,
) -> bool:
    cursor = await connection.execute(
        """
        UPDATE deliveries
        SET claim_expires_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE id = %s
          AND generation = %s
          AND claim_token = %s
          AND claim_expires_at > now()
          AND state IN ('pending', 'retrying')
        RETURNING id
        """,
        (lease_seconds, delivery_id, generation, token),
    )
    return await cursor.fetchone() is not None


async def settle_destination_changed_delivery(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: UUID,
    generation: int,
) -> bool:
    cursor = await connection.execute(
        """
        SELECT attempt_count
        FROM deliveries
        WHERE tenant_id = %s AND id = %s AND generation = %s
          AND state IN ('pending', 'retrying')
        FOR UPDATE
        """,
        (tenant_id, delivery_id, generation),
    )
    row = await cursor.fetchone()
    if row is None:
        return False
    await connection.execute(
        """
        INSERT INTO delivery_attempts (
            tenant_id, delivery_id, attempt_number, generation, outcome, http_status, latency_ms
        )
        VALUES (%s, %s, %s, %s, 'destination_changed', NULL, NULL)
        """,
        (tenant_id, delivery_id, int(row[0]) + 1, generation),
    )
    await connection.execute(
        """
        UPDATE deliveries
        SET state = 'dead_letter',
            attempt_count = attempt_count + 1,
            generation_attempt_count = generation_attempt_count + 1,
            last_outcome = 'destination_changed',
            claim_token = NULL,
            claim_expires_at = NULL,
            completed_at = now(),
            updated_at = now()
        WHERE tenant_id = %s AND id = %s AND generation = %s
        """,
        (tenant_id, delivery_id, generation),
    )
    return True


async def lock_claimed_delivery(
    connection: AsyncConnection[Row],
    delivery_id: UUID,
    generation: int,
    token: UUID,
) -> tuple[str, str, int, int] | None:
    cursor = await connection.execute(
        """
        SELECT tenant_id, endpoint_id, attempt_count, generation_attempt_count
        FROM deliveries
        WHERE id = %s
          AND generation = %s
          AND claim_token = %s
          AND claim_expires_at > now()
          AND state IN ('pending', 'retrying')
        FOR UPDATE
        """,
        (delivery_id, generation, token),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1]), int(row[2]), int(row[3])


async def record_attempt_and_update_delivery(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: UUID,
    attempt_number: int,
    generation: int,
    outcome_kind: Literal["success", "retry", "permanent"],
    http_status: int | None,
    latency_ms: int | None,
    response_snippet: bytes,
    new_state: DeliveryState,
    next_generation: int,
    retry_delay_seconds: float,
    should_retry: bool,
) -> datetime | None:
    capped_snippet = (
        response_snippet[:MAX_RESPONSE_SNIPPET_BYTES] if response_snippet else None
    )
    await connection.execute(
        """
        INSERT INTO delivery_attempts (
            tenant_id, delivery_id, attempt_number, generation,
            outcome, http_status, latency_ms, response_snippet
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            tenant_id,
            delivery_id,
            attempt_number,
            generation,
            outcome_kind,
            http_status,
            latency_ms,
            capped_snippet,
        ),
    )
    cursor = await connection.execute(
        """
        UPDATE deliveries
        SET state = %s,
            attempt_count = attempt_count + 1,
            generation_attempt_count = generation_attempt_count + 1,
            generation = %s,
            next_attempt_at = now() + make_interval(secs => %s),
            claim_token = NULL,
            claim_expires_at = NULL,
            last_outcome = %s,
            updated_at = now(),
            completed_at = CASE WHEN %s THEN NULL ELSE now() END
        WHERE tenant_id = %s AND id = %s
        RETURNING next_attempt_at
        """,
        (
            new_state,
            next_generation,
            retry_delay_seconds if should_retry else 0.0,
            outcome_kind,
            should_retry,
            tenant_id,
            delivery_id,
        ),
    )
    row = await cursor.fetchone()
    return row[0] if row is not None and should_retry else None


async def list_deliveries_rows(
    connection: AsyncConnection[Row],
    tenant_id: str,
    state: str | None,
    event_id: str | None,
    endpoint_id: str | None,
    position: list[Any] | None,
    limit: int,
) -> list[tuple[Any, ...]]:
    cursor = await connection.execute(
        f"""
        SELECT {DELIVERY_COLUMNS}
        FROM deliveries
        WHERE tenant_id = %s
          AND (%s::text IS NULL OR state = %s)
          AND (%s::uuid IS NULL OR event_id = %s::uuid)
          AND (%s::uuid IS NULL OR endpoint_id = %s::uuid)
          AND (%s::timestamptz IS NULL OR (created_at, id) > (%s::timestamptz, %s::uuid))
        ORDER BY created_at, id
        LIMIT %s
        """,
        (
            tenant_id,
            state,
            state,
            event_id,
            event_id,
            endpoint_id,
            endpoint_id,
            position[0] if position else None,
            position[0] if position else None,
            position[1] if position else None,
            limit + 1,
        ),
    )
    return list(await cursor.fetchall())


async def find_delivery_row(
    connection: AsyncConnection[Row], tenant_id: str, delivery_id: str
) -> tuple[Any, ...] | None:
    cursor = await connection.execute(
        f"""
        SELECT {DELIVERY_COLUMNS}
        FROM deliveries
        WHERE tenant_id = %s AND id = %s
        """,
        (tenant_id, delivery_id),
    )
    return await cursor.fetchone()


async def delivery_exists(
    connection: AsyncConnection[Row], tenant_id: str, delivery_id: str
) -> bool:
    cursor = await connection.execute(
        "SELECT 1 FROM deliveries WHERE tenant_id = %s AND id = %s",
        (tenant_id, delivery_id),
    )
    return await cursor.fetchone() is not None


async def list_attempt_views(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: str,
    after_attempt: int,
    limit: int,
) -> list[DeliveryAttemptView]:
    cursor = await connection.execute(
        """
        SELECT attempt_number, generation, outcome, http_status, latency_ms, created_at
        FROM delivery_attempts
        WHERE tenant_id = %s AND delivery_id = %s AND attempt_number > %s
        ORDER BY attempt_number
        LIMIT %s
        """,
        (tenant_id, delivery_id, after_attempt, limit + 1),
    )
    return [
        DeliveryAttemptView(
            attempt_number=int(row[0]),
            generation=int(row[1]),
            outcome=str(row[2]),
            http_status=int(row[3]) if row[3] is not None else None,
            latency_ms=int(row[4]) if row[4] is not None else None,
            created_at=row[5],
        )
        for row in await cursor.fetchall()
    ]


async def acquire_replay_lock(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: str,
    operation_key: str,
) -> None:
    await connection.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"replay:{tenant_id}:{delivery_id}:{operation_key}",),
    )


async def lock_delivery_for_replay(
    connection: AsyncConnection[Row], tenant_id: str, delivery_id: str
) -> tuple[str, str, int, str, int, str | None] | None:
    cursor = await connection.execute(
        """
        SELECT id, endpoint_id, destination_revision, state, generation, last_outcome
        FROM deliveries
        WHERE tenant_id = %s AND id = %s
        FOR UPDATE
        """,
        (tenant_id, delivery_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1]), int(row[2]), str(row[3]), int(row[4]), row[5]


async def find_replay_key(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: str,
    operation_key: str,
) -> int | None:
    cursor = await connection.execute(
        """
        SELECT generation
        FROM delivery_replay_keys
        WHERE tenant_id = %s AND delivery_id = %s AND operation_key = %s
        """,
        (tenant_id, delivery_id, operation_key),
    )
    row = await cursor.fetchone()
    return int(row[0]) if row is not None else None


async def apply_delivery_replay(
    connection: AsyncConnection[Row],
    tenant_id: str,
    delivery_id: str,
    actor: str,
    operation_key: str,
    new_generation: int,
) -> None:
    await connection.execute(
        """
        UPDATE deliveries
        SET state = 'pending',
            generation = %s,
            generation_attempt_count = 0,
            next_attempt_at = now(),
            claim_token = NULL,
            claim_expires_at = NULL,
            completed_at = NULL,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (new_generation, tenant_id, delivery_id),
    )
    await connection.execute(
        """
        INSERT INTO delivery_replay_keys (tenant_id, delivery_id, operation_key, generation)
        VALUES (%s, %s, %s, %s)
        """,
        (tenant_id, delivery_id, operation_key, new_generation),
    )
    await connection.execute(
        """
        INSERT INTO delivery_audit (tenant_id, delivery_id, credential_id, generation, action)
        VALUES (%s, %s, %s, %s, 'replay')
        """,
        (tenant_id, delivery_id, actor, new_generation),
    )


async def list_pending_endpoint_revisions(
    connection: AsyncConnection[Row], limit: int
) -> list[tuple[str, str, int]]:
    """Return bounded distinct (tenant_id, endpoint_id, destination_revision) tuples."""
    cursor = await connection.execute(
        """
        SELECT DISTINCT tenant_id, endpoint_id, destination_revision
        FROM deliveries
        WHERE state IN ('pending', 'retrying')
        LIMIT %s
        """,
        (limit,),
    )
    return [(str(row[0]), str(row[1]), int(row[2])) for row in await cursor.fetchall()]


async def oldest_eligible_delivery_age_seconds(database: Database) -> float:
    async with database.transaction() as connection:
        cursor = await connection.execute(
            """
            SELECT COALESCE(
                GREATEST(0, EXTRACT(EPOCH FROM (now() - min(next_attempt_at)))),
                0
            )
            FROM deliveries
            WHERE state IN ('pending', 'retrying')
              AND next_attempt_at <= now()
              AND (claim_expires_at IS NULL OR claim_expires_at <= now())
            """
        )
        row = await cursor.fetchone()
        return float(row[0]) if row is not None and row[0] is not None else 0.0
