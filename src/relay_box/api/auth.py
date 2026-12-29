"""Fail-closed route dependency; the tenant module supplies the resolver."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Protocol

from fastapi import Depends, Request
from starlette.exceptions import HTTPException

from relay_box.api.middleware.rate_limiter import rate_limit
from relay_box.api.runtime import request_runtime
from relay_box.core.security import api_key_digest
from relay_box.infrastructure.database import Database
from relay_box.modules.tenants import TenantAuthenticator


@dataclass(frozen=True, slots=True)
class TenantContext:
    tenant_id: str
    credential_id: str = ""
    scopes: frozenset[str] = frozenset()


class TenantResolver(Protocol):
    async def resolve(self, key_digest: bytes) -> TenantContext | None: ...


class DatabaseTenantResolver:
    def __init__(self, database: Database) -> None:
        self._authenticator = TenantAuthenticator(database)

    async def resolve(self, key_digest: bytes) -> TenantContext | None:
        principal = await self._authenticator.resolve(key_digest)
        if principal is None:
            return None
        return TenantContext(
            principal.tenant_id, principal.credential_id, principal.scopes
        )


def require_scope(tenant: TenantContext, scope: str) -> None:
    """Reject access unless the authenticated credential grants this capability."""
    if scope not in tenant.scopes:
        raise HTTPException(403)


def require_scoped_tenant(
    scope: str,
) -> Callable[..., Awaitable[TenantContext]]:
    """Return a dependency that authenticates and authorizes before body validation."""

    async def dependency(
        tenant: Annotated[TenantContext, Depends(require_tenant)],
    ) -> TenantContext:
        require_scope(tenant, scope)
        return tenant

    return dependency


async def require_tenant(request: Request) -> TenantContext:
    credentials = request.headers.getlist("authorization")
    value = credentials[0] if len(credentials) == 1 else ""
    scheme, _, token = value.partition(" ")
    resolver: TenantResolver | None = getattr(
        request.app.state, "tenant_resolver", None
    )
    if (
        resolver is not None
        and scheme.lower() == "bearer"
        and 1 <= len(token) <= 128
        and token.isascii()
        and not any(character.isspace() for character in token)
    ):
        tenant = await resolver.resolve(api_key_digest(token))
        if tenant is not None:
            status, headers = await rate_limit(
                request_runtime(request), "tenant", tenant.tenant_id
            )
            if status:
                raise HTTPException(status, headers=headers)
            request.state.tenant_quota = headers
            return tenant
    raise HTTPException(401, headers={"WWW-Authenticate": "Bearer"})
