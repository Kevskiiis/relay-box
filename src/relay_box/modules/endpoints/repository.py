"""SQL persistence for endpoints, idempotency keys, and audit history."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection

from relay_box.core.security import EncryptedSecret
from relay_box.infrastructure.database import Row
from relay_box.modules.endpoints.schemas import (
    EndpointHealth,
    EndpointMatch,
    EndpointStatus,
    EndpointView,
)

COLUMNS = (
    "id, url, events, status, circuit_open, destination_revision, "
    "version, created_at, updated_at"
)


def row_to_view(row: tuple[Any, ...] | None) -> EndpointView:
    if row is None:
        raise RuntimeError("endpoint row missing")
    return EndpointView(
        id=str(row[0]),
        url=str(row[1]),
        events=list(row[2]),
        status=row[3],
        circuit_open=bool(row[4]),
        destination_revision=int(row[5]),
        version=int(row[6]),
        created_at=row[7],
        updated_at=row[8],
    )


async def acquire_create_lock(
    connection: AsyncConnection[Row], tenant_id: str, operation_key: str
) -> None:
    await connection.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"endpoint:{tenant_id}:{operation_key}",),
    )


async def find_create_key(
    connection: AsyncConnection[Row], tenant_id: str, operation_key: str
) -> tuple[bytes, str] | None:
    cursor = await connection.execute(
        """
        SELECT fingerprint, endpoint_id
        FROM endpoint_create_keys
        WHERE tenant_id = %s AND operation_key = %s
        """,
        (tenant_id, operation_key),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return bytes(row[0]), str(row[1])


async def insert_create_key(
    connection: AsyncConnection[Row],
    tenant_id: str,
    operation_key: str,
    fingerprint: bytes,
    endpoint_id: str,
) -> None:
    await connection.execute(
        """
        INSERT INTO endpoint_create_keys (tenant_id, operation_key, fingerprint, endpoint_id)
        VALUES (%s, %s, %s, %s)
        """,
        (tenant_id, operation_key, fingerprint, endpoint_id),
    )


async def insert_endpoint(
    connection: AsyncConnection[Row],
    endpoint_id: str,
    tenant_id: str,
    url: str,
    events: list[str],
    sealed: EncryptedSecret,
) -> EndpointView:
    cursor = await connection.execute(
        f"""
        INSERT INTO endpoints (
            id, tenant_id, url, events,
            secret_key_id, secret_nonce, secret_ciphertext
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        RETURNING {COLUMNS}
        """,
        (
            endpoint_id,
            tenant_id,
            url,
            events,
            sealed.key_id,
            sealed.nonce,
            sealed.ciphertext,
        ),
    )
    return row_to_view(await cursor.fetchone())


async def insert_endpoint_audit(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    credential_id: str,
    action: str,
) -> None:
    await connection.execute(
        """
        INSERT INTO endpoint_audit (tenant_id, endpoint_id, credential_id, action)
        VALUES (%s, %s, %s, %s)
        """,
        (tenant_id, endpoint_id, credential_id, action),
    )


async def find_endpoint(
    connection: AsyncConnection[Row], tenant_id: str, endpoint_id: str
) -> EndpointView | None:
    cursor = await connection.execute(
        f"SELECT {COLUMNS} FROM endpoints WHERE tenant_id = %s AND id = %s",
        (tenant_id, endpoint_id),
    )
    row = await cursor.fetchone()
    return row_to_view(row) if row is not None else None


async def lock_endpoint_with_rotation_state(
    connection: AsyncConnection[Row], tenant_id: str, endpoint_id: str
) -> tuple[EndpointView, bool] | None:
    cursor = await connection.execute(
        f"""
        SELECT {COLUMNS}, (previous_expires_at IS NOT NULL AND previous_expires_at > now())
        FROM endpoints
        WHERE tenant_id = %s AND id = %s
        FOR UPDATE
        """,
        (tenant_id, endpoint_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return row_to_view(row[:9]), bool(row[9])


async def list_endpoints_page(
    connection: AsyncConnection[Row],
    tenant_id: str,
    status: str | None,
    position: list[str] | None,
    limit: int,
) -> list[EndpointView]:
    cursor = await connection.execute(
        f"""
        SELECT {COLUMNS}
        FROM endpoints
        WHERE tenant_id = %s
          AND (%s::text IS NULL OR status = %s)
          AND (%s::timestamptz IS NULL OR (created_at, id) > (%s::timestamptz, %s::uuid))
        ORDER BY created_at, id
        LIMIT %s
        """,
        (
            tenant_id,
            status,
            status,
            position[0] if position else None,
            position[0] if position else None,
            position[1] if position else None,
            limit + 1,
        ),
    )
    return [row_to_view(row) for row in await cursor.fetchall()]


async def rotate_endpoint_secret(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    sealed: EncryptedSecret,
) -> None:
    await connection.execute(
        """
        UPDATE endpoints
        SET previous_key_id = secret_key_id,
            previous_nonce = secret_nonce,
            previous_ciphertext = secret_ciphertext,
            previous_expires_at = now() + interval '24 hours',
            secret_key_id = %s,
            secret_nonce = %s,
            secret_ciphertext = %s,
            version = version + 1,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (sealed.key_id, sealed.nonce, sealed.ciphertext, tenant_id, endpoint_id),
    )


async def update_endpoint_config(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    url: str,
    events: list[str],
    status: EndpointStatus,
    requested_status: EndpointStatus | None,
    destination_changed: bool,
) -> None:
    await connection.execute(
        """
        UPDATE endpoints
        SET url = %s,
            events = %s,
            status = %s,
            circuit_open = CASE WHEN %s = 'active' THEN false ELSE circuit_open END,
            circuit_opened_at = CASE WHEN %s = 'active' THEN NULL ELSE circuit_opened_at END,
            failure_count = CASE WHEN %s = 'active' THEN 0 ELSE failure_count END,
            destination_revision = destination_revision + CASE WHEN %s THEN 1 ELSE 0 END,
            version = version + 1,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (
            url,
            events,
            status,
            requested_status,
            requested_status,
            requested_status,
            destination_changed,
            tenant_id,
            endpoint_id,
        ),
    )


async def list_matching_active_endpoints(
    connection: AsyncConnection[Row], tenant_id: str, event_type: str
) -> list[EndpointMatch]:
    """Select active endpoints matching event_type or wildcard within caller transaction."""
    cursor = await connection.execute(
        """
        SELECT id, url, destination_revision
        FROM endpoints
        WHERE tenant_id = %s
          AND status = 'active'
          AND events && ARRAY[%s, '*']::text[]
        ORDER BY id
        """,
        (tenant_id, event_type),
    )
    return [
        EndpointMatch(id=str(row[0]), url=str(row[1]), destination_revision=int(row[2]))
        for row in await cursor.fetchall()
    ]


async def get_endpoint_health_map(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_ids: Sequence[str],
    *,
    for_update: bool = False,
) -> dict[str, EndpointHealth]:
    """Batch-load non-secret endpoint health state for tenant-scoped delivery checks."""
    unique_ids = sorted(set(endpoint_ids))
    if not unique_ids:
        return {}
    lock_clause = " FOR UPDATE" if for_update else ""
    cursor = await connection.execute(
        f"""
        SELECT id, status, circuit_open, destination_revision
        FROM endpoints
        WHERE tenant_id = %s AND id = ANY(%s::uuid[])
        ORDER BY id{lock_clause}
        """,
        (tenant_id, unique_ids),
    )
    return {
        str(row[0]): EndpointHealth(
            id=str(row[0]),
            status=row[1],
            circuit_open=bool(row[2]),
            destination_revision=int(row[3]),
        )
        for row in await cursor.fetchall()
    }


async def lock_endpoint_secret_row(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    circuit_cooldown_seconds: int,
) -> (
    tuple[
        str,
        EndpointStatus,
        bool,
        int,
        EncryptedSecret,
        EncryptedSecret | None,
        datetime | None,
    ]
    | None
):
    cursor = await connection.execute(
        """
        SELECT id, status, circuit_open, destination_revision,
               secret_key_id, secret_nonce, secret_ciphertext,
               previous_key_id, previous_nonce, previous_ciphertext,
               previous_expires_at,
               (previous_expires_at IS NOT NULL AND previous_expires_at > now()),
               (circuit_open AND circuit_opened_at IS NOT NULL
                AND circuit_opened_at <= now() - make_interval(secs => %s))
        FROM endpoints
        WHERE tenant_id = %s AND id = %s
        FOR UPDATE
        """,
        (circuit_cooldown_seconds, tenant_id, endpoint_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    effective_circuit_open = bool(row[2]) and not bool(row[12])
    active_secret = EncryptedSecret(str(row[4]), bytes(row[5]), bytes(row[6]))
    previous_secret: EncryptedSecret | None = None
    grace_until: datetime | None = None
    if (
        bool(row[11])
        and row[7] is not None
        and row[8] is not None
        and row[9] is not None
    ):
        previous_secret = EncryptedSecret(str(row[7]), bytes(row[8]), bytes(row[9]))
        grace_until = row[10]
    return (
        str(row[0]),
        row[1],
        effective_circuit_open,
        int(row[3]),
        active_secret,
        previous_secret,
        grace_until,
    )


async def reset_circuit_on_success(
    connection: AsyncConnection[Row], tenant_id: str, endpoint_id: str
) -> None:
    await connection.execute(
        """
        UPDATE endpoints
        SET version = version + CASE WHEN circuit_open THEN 1 ELSE 0 END,
            circuit_open = false,
            circuit_opened_at = NULL,
            failure_count = 0,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (tenant_id, endpoint_id),
    )


async def lock_circuit_state(
    connection: AsyncConnection[Row], tenant_id: str, endpoint_id: str
) -> tuple[bool, int] | None:
    cursor = await connection.execute(
        """
        SELECT circuit_open, failure_count
        FROM endpoints
        WHERE tenant_id = %s AND id = %s
        FOR UPDATE
        """,
        (tenant_id, endpoint_id),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return bool(row[0]), int(row[1])


async def update_circuit_on_failure(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    next_failures: int,
    should_open: bool,
    newly_opened: bool,
    was_open: bool,
) -> None:
    await connection.execute(
        """
        UPDATE endpoints
        SET failure_count = %s,
            circuit_open = %s,
            circuit_opened_at = CASE
                WHEN %s THEN now()
                WHEN %s THEN circuit_opened_at
                ELSE NULL
            END,
            version = version + CASE WHEN %s THEN 1 ELSE 0 END,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        """,
        (
            next_failures,
            should_open,
            newly_opened,
            was_open,
            newly_opened,
            tenant_id,
            endpoint_id,
        ),
    )


async def clear_previous_secret_for_endpoint(
    connection: AsyncConnection[Row], tenant_id: str, endpoint_id: str
) -> bool:
    """Immediately clear the previous signing secret slot and bump endpoint version."""
    cursor = await connection.execute(
        """
        UPDATE endpoints
        SET previous_key_id = NULL,
            previous_nonce = NULL,
            previous_ciphertext = NULL,
            previous_expires_at = NULL,
            version = version + 1,
            updated_at = now()
        WHERE tenant_id = %s AND id = %s
        RETURNING id
        """,
        (tenant_id, endpoint_id),
    )
    return await cursor.fetchone() is not None


async def clear_expired_previous_secrets(
    connection: AsyncConnection[Row], limit: int
) -> int:
    cursor = await connection.execute(
        """
        UPDATE endpoints
        SET previous_key_id = NULL,
            previous_nonce = NULL,
            previous_ciphertext = NULL,
            previous_expires_at = NULL,
            updated_at = now()
        WHERE id IN (
            SELECT id FROM endpoints
            WHERE previous_expires_at IS NOT NULL
              AND previous_expires_at <= now()
            ORDER BY previous_expires_at, id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        )
        """,
        (limit,),
    )
    return cursor.rowcount
