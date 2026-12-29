"""SQL persistence for the immutable events table."""

from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from relay_box.infrastructure.database import Row
from relay_box.modules.events.schemas import EventDeliveryPayload, EventMetadata


async def acquire_tenant_ingest_lock(
    connection: AsyncConnection[Row], tenant_id: str
) -> None:
    await connection.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"event:{tenant_id}",),
    )


async def find_event_by_idempotency_key(
    connection: AsyncConnection[Row], tenant_id: str, idempotency_key: str
) -> tuple[str, bytes, int] | None:
    cursor = await connection.execute(
        """
        SELECT id, fingerprint, queued_deliveries
        FROM events
        WHERE tenant_id = %s AND idempotency_key = %s
        """,
        (tenant_id, idempotency_key),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return str(row[0]), bytes(row[1]), int(row[2])


async def find_event_metadata(
    connection: AsyncConnection[Row], tenant_id: str, event_id: str
) -> EventMetadata | None:
    cursor = await connection.execute(
        """
        SELECT id, event_type, queued_deliveries, created_at
        FROM events
        WHERE tenant_id = %s AND id = %s
        """,
        (tenant_id, event_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return EventMetadata(
        event_id=str(row[0]),
        event_type=str(row[1]),
        queued_deliveries=int(row[2]),
        created_at=row[3],
    )


async def get_event_for_delivery(
    connection: AsyncConnection[Row], tenant_id: str, event_id: str
) -> EventDeliveryPayload | None:
    """Return immutable event payload for worker-only webhook signing and dispatch."""
    cursor = await connection.execute(
        """
        SELECT id, event_type, payload
        FROM events
        WHERE tenant_id = %s AND id = %s
        """,
        (tenant_id, event_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return EventDeliveryPayload(
        event_id=str(row[0]), event_type=str(row[1]), payload=row[2]
    )


async def insert_event(
    connection: AsyncConnection[Row],
    event_id: str,
    tenant_id: str,
    event_type: str,
    payload: dict[str, Any],
    idempotency_key: str,
    digest: bytes,
    queued_deliveries: int,
) -> None:
    await connection.execute(
        """
        INSERT INTO events (
            id, tenant_id, event_type, payload,
            idempotency_key, fingerprint, queued_deliveries
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            event_id,
            tenant_id,
            event_type,
            Jsonb(payload),
            idempotency_key,
            digest,
            queued_deliveries,
        ),
    )
