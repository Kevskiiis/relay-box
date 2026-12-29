import asyncio
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest

from relay_box.core.security import api_key_digest
from relay_box.modules.tenants import TenantAuthenticator, TenantOperator


class Cursor:
    def __init__(self, row: tuple[Any, ...] | None = (1,)) -> None:
        self._row = row

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._row


class FakeDatabase:
    def __init__(self, rows: list[tuple[Any, ...] | None] | None = None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self._rows = list(rows) if rows is not None else None

    @asynccontextmanager
    async def transaction(self) -> Any:
        yield self

    async def execute(self, sql: str, params: Any) -> Cursor:
        self.calls.append((sql, params))
        if self._rows is not None and self._rows:
            return Cursor(self._rows.pop(0))
        return Cursor((1,))


def test_authenticator_returns_principal_or_none() -> None:
    tenant_id, cred_id = uuid4(), uuid4()
    db = FakeDatabase(rows=[(tenant_id, cred_id, ["events:write"]), None])
    auth = TenantAuthenticator(db)  # type: ignore[arg-type]
    principal = asyncio.run(auth.resolve(b"d" * 32))
    assert principal is not None
    assert principal.tenant_id == str(tenant_id)
    assert principal.credential_id == str(cred_id)
    assert principal.scopes == frozenset({"events:write"})
    assert asyncio.run(auth.resolve(b"e" * 32)) is None


def test_issue_stores_digest_and_audits_without_key() -> None:
    db = FakeDatabase()
    issued = asyncio.run(
        TenantOperator(db).issue(uuid4(), ["events:write"], "operator")  # type: ignore[arg-type]
    )
    assert db.calls[1][1][2] == api_key_digest(issued.key)
    assert issued.key not in repr(db.calls)
    assert issued.key not in repr(issued)
    assert issued.key not in str(db.calls[2])
    assert db.calls[2][1][4] == "credential.issue"


def test_revoke_is_tenant_scoped_and_audited() -> None:
    db = FakeDatabase()
    tenant_id, credential_id = uuid4(), uuid4()
    asyncio.run(TenantOperator(db).revoke(tenant_id, credential_id, "operator"))  # type: ignore[arg-type]
    assert db.calls[0][1] == (tenant_id, credential_id)
    assert db.calls[1][1][4] == "credential.revoke"


def test_issue_rejects_unknown_scope_before_transaction() -> None:
    db = FakeDatabase()
    with pytest.raises(ValueError):
        asyncio.run(TenantOperator(db).issue(uuid4(), ["admin"], "operator"))  # type: ignore[arg-type]
    assert not db.calls
