"""Typed contracts for tenant authentication and operator provisioning."""

from dataclasses import dataclass, field
from uuid import UUID

SCOPES = frozenset(
    {
        "events:write",
        "events:read",
        "endpoints:write",
        "endpoints:read",
        "endpoints:rotate-secret",
        "deliveries:read",
        "deliveries:replay",
    }
)


@dataclass(frozen=True, slots=True)
class Principal:
    tenant_id: str
    credential_id: str
    scopes: frozenset[str]


@dataclass(frozen=True, slots=True)
class IssuedCredential:
    tenant_id: UUID
    credential_id: UUID
    key: str = field(repr=False)
