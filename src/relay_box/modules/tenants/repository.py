"""SQL persistence for tenants, scoped credentials, and operator audit records."""

from datetime import datetime
from uuid import UUID

from psycopg import AsyncConnection

from relay_box.infrastructure.database import Row


async def find_active_credential(
    connection: AsyncConnection[Row], key_digest: bytes
) -> tuple[str, str, frozenset[str]] | None:
    cursor = await connection.execute(
        """
        SELECT t.id, c.id, c.scopes
        FROM tenant_credentials AS c
        JOIN tenants AS t ON t.id = c.tenant_id
        WHERE c.key_digest = %s
          AND t.active
          AND c.revoked_at IS NULL
          AND (c.expires_at IS NULL OR c.expires_at > now())
        """,
        (key_digest,),
    )
    row = await cursor.fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1]), frozenset(row[2])


async def insert_tenant(
    connection: AsyncConnection[Row], tenant_id: UUID, name: str
) -> None:
    await connection.execute(
        "INSERT INTO tenants (id, name) VALUES (%s, %s)", (tenant_id, name)
    )


async def lock_active_tenant(
    connection: AsyncConnection[Row], tenant_id: UUID
) -> bool:
    cursor = await connection.execute(
        "SELECT id FROM tenants WHERE id = %s AND active FOR UPDATE", (tenant_id,)
    )
    return await cursor.fetchone() is not None


async def insert_credential(
    connection: AsyncConnection[Row],
    credential_id: UUID,
    tenant_id: UUID,
    key_digest: bytes,
    scopes: list[str],
    expires_at: datetime | None,
) -> None:
    await connection.execute(
        """
        INSERT INTO tenant_credentials (id, tenant_id, key_digest, scopes, expires_at)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (credential_id, tenant_id, key_digest, scopes, expires_at),
    )


async def revoke_credential(
    connection: AsyncConnection[Row], tenant_id: UUID, credential_id: UUID
) -> bool:
    cursor = await connection.execute(
        """
        UPDATE tenant_credentials
        SET revoked_at = now()
        WHERE tenant_id = %s AND id = %s AND revoked_at IS NULL
        RETURNING id
        """,
        (tenant_id, credential_id),
    )
    return await cursor.fetchone() is not None


async def insert_operator_audit(
    connection: AsyncConnection[Row],
    audit_id: UUID,
    tenant_id: UUID,
    operator_id: str,
    action: str,
    *,
    credential_id: UUID | None = None,
) -> None:
    if credential_id is None:
        await connection.execute(
            """
            INSERT INTO tenant_operator_audit (id, tenant_id, operator_id, action)
            VALUES (%s, %s, %s, %s)
            """,
            (audit_id, tenant_id, operator_id, action),
        )
    else:
        await connection.execute(
            """
            INSERT INTO tenant_operator_audit (id, tenant_id, credential_id, operator_id, action)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (audit_id, tenant_id, credential_id, operator_id, action),
        )
