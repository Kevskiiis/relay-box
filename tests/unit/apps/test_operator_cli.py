"""Unit tests for operator CLI parsing and emergency secret revocation dispatch."""

import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pytest import MonkeyPatch

from relay_box.apps import operator_cli


def test_operator_cli_parses_revoke_previous_secret() -> None:
    tenant_id, endpoint_id = uuid4(), uuid4()
    args = operator_cli.parser().parse_args(
        [
            "--operator",
            "sec-ops",
            "revoke-previous-secret",
            str(tenant_id),
            str(endpoint_id),
        ]
    )
    assert args.command == "revoke-previous-secret"
    assert args.operator == "sec-ops"
    assert args.tenant_id == tenant_id
    assert args.endpoint_id == endpoint_id


def test_operator_cli_dispatches_revoke_previous_secret(
    monkeypatch: MonkeyPatch,
) -> None:
    tenant_id, endpoint_id = uuid4(), uuid4()
    fake_db = AsyncMock()
    monkeypatch.setattr(operator_cli, "Database", lambda _cfg: fake_db)
    revoke_mock = AsyncMock(return_value=True)
    monkeypatch.setattr(operator_cli, "revoke_previous_secret", revoke_mock)
    args = operator_cli.parser().parse_args(
        [
            "--operator",
            "sec-ops",
            "revoke-previous-secret",
            str(tenant_id),
            str(endpoint_id),
        ]
    )
    asyncio.run(operator_cli.run(args))
    revoke_mock.assert_awaited_once_with(
        fake_db, str(tenant_id), str(endpoint_id), "sec-ops"
    )
    fake_db.close.assert_awaited_once()

    revoke_mock.return_value = False
    with pytest.raises(ValueError, match="endpoint not found"):
        asyncio.run(operator_cli.run(args))
