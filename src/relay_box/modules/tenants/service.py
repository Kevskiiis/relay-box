"""Tenant authentication and operator-only credential provisioning services."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from relay_box.core.security import api_key_digest, generate_api_key
from relay_box.infrastructure.database import Database
from relay_box.modules.tenants import repository
from relay_box.modules.tenants.schemas import SCOPES, IssuedCredential, Principal


def _validate_identity(value: str) -> str:
    if not value.strip() or len(value) > 200 or any(ord(c) < 32 for c in value):
        raise ValueError("identity must be 1–200 printable characters")
    return value


def _validate_scopes(scopes: list[str]) -> list[str]:
    if not scopes or not set(scopes) <= SCOPES:
        raise ValueError("at least one recognized scope is required")
    return sorted(set(scopes))


class TenantAuthenticator:
    """Resolve active, unexpired credentials without caching revocations."""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def resolve(self, key_digest: bytes) -> Principal | None:
        async with self._database.transaction() as connection:
            found = await repository.find_active_credential(connection, key_digest)
        if found is None:
            return None
        return Principal(tenant_id=found[0], credential_id=found[1], scopes=found[2])


class TenantOperator:
    """Transactional operator-only tenant and credential lifecycle management."""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def create_tenant(self, name: str, operator: str) -> UUID:
        name = _validate_identity(name)
        operator = _validate_identity(operator)
        tenant_id = uuid4()
        async with self._database.transaction() as connection:
            await repository.insert_tenant(connection, tenant_id, name)
            await repository.insert_operator_audit(
                connection, uuid4(), tenant_id, operator, "tenant.create"
            )
        return tenant_id

    async def issue(
        self,
        tenant_id: UUID,
        scopes: list[str],
        operator: str,
        expires_at: datetime | None = None,
    ) -> IssuedCredential:
        operator = _validate_identity(operator)
        normalized_scopes = _validate_scopes(scopes)
        if expires_at is not None and (
            expires_at.utcoffset() is None or expires_at <= datetime.now(UTC)
        ):
            raise ValueError("expiry must be a future timezone-aware timestamp")
        credential_id = uuid4()
        raw_key = generate_api_key()
        async with self._database.transaction() as connection:
            if not await repository.lock_active_tenant(connection, tenant_id):
                raise ValueError("active tenant not found")
            await repository.insert_credential(
                connection,
                credential_id,
                tenant_id,
                api_key_digest(raw_key),
                normalized_scopes,
                expires_at,
            )
            await repository.insert_operator_audit(
                connection,
                uuid4(),
                tenant_id,
                operator,
                "credential.issue",
                credential_id=credential_id,
            )
        return IssuedCredential(tenant_id, credential_id, raw_key)

    async def revoke(self, tenant_id: UUID, credential_id: UUID, operator: str) -> None:
        operator = _validate_identity(operator)
        async with self._database.transaction() as connection:
            if not await repository.revoke_credential(
                connection, tenant_id, credential_id
            ):
                raise ValueError("active credential not found")
            await repository.insert_operator_audit(
                connection,
                uuid4(),
                tenant_id,
                operator,
                "credential.revoke",
                credential_id=credential_id,
            )
