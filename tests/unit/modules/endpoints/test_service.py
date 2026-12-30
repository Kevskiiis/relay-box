import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pytest import MonkeyPatch

from relay_box.core.security import SecretCipher
from relay_box.modules.endpoints import (
    EndpointError,
    EndpointService,
    EndpointView,
    record_endpoint_delivery_outcome,
    revoke_previous_secret,
)
from relay_box.modules.endpoints import repository as repo


def _view(
    *,
    version: int = 1,
    status: str = "active",
    circuit_open: bool = False,
    url: str = "https://hooks.example.com/a",
    revision: int = 1,
) -> EndpointView:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    return EndpointView(
        id=str(uuid4()),
        url=url,
        events=["order.created"],
        status=status,  # type: ignore[arg-type]
        circuit_open=circuit_open,
        destination_revision=revision,
        version=version,
        created_at=now,
        updated_at=now,
    )


class FakeDB:
    def transaction(self) -> AsyncMock:
        cm = AsyncMock()
        cm.__aenter__.return_value = AsyncMock()
        cm.__aexit__.return_value = None
        return cm


def test_cursor_is_bound_to_tenant_and_filter() -> None:
    cipher = SecretCipher({"v1": b"k" * 32}, "v1")
    service = EndpointService(FakeDB(), cipher, b"c" * 32)  # type: ignore[arg-type]
    pos = ["2026-01-01T00:00:00+00:00", str(uuid4())]
    cursor = service._encode_cursor("tenant-a", "active", pos)
    assert service._decode_cursor(cursor, "tenant-a", "active") == pos
    with pytest.raises(EndpointError):
        service._decode_cursor(cursor, "tenant-b", "active")
    with pytest.raises(EndpointError):
        service._decode_cursor(cursor, "tenant-a", "paused")


def test_mutate_rejects_wildcard_and_weak_etags() -> None:
    cipher = SecretCipher({"v1": b"k" * 32}, "v1")
    service = EndpointService(FakeDB(), cipher, b"c" * 32)  # type: ignore[arg-type]
    for bad in ("*", 'W/"1"'):
        with pytest.raises(EndpointError) as exc:
            asyncio.run(
                service.mutate("t", "a", str(uuid4()), bad, {"status": "paused"})
            )
        assert exc.value.status == 412


def test_url_change_and_resume_hooks_fire_and_rotation_blocks_overlap(
    monkeypatch: MonkeyPatch,
) -> None:
    cipher = SecretCipher({"v1": b"k" * 32}, "v1")
    changed_hook = AsyncMock(return_value=2)
    resumed_hook = AsyncMock(return_value=3)
    service = EndpointService(
        FakeDB(),  # type: ignore[arg-type]
        cipher,
        b"c" * 32,
        on_destination_changed=changed_hook,
        on_endpoint_resumed=resumed_hook,
    )
    current = _view(version=1, status="paused", circuit_open=True, revision=1)
    updated_url = _view(version=2, url="https://hooks.example.com/b", revision=2)
    updated_resume = _view(version=2, status="active", circuit_open=False, revision=1)

    monkeypatch.setattr(repo, "update_endpoint_config", AsyncMock())
    monkeypatch.setattr(repo, "insert_endpoint_audit", AsyncMock())
    monkeypatch.setattr(
        repo,
        "lock_endpoint_with_rotation_state",
        AsyncMock(return_value=(current, False)),
    )
    monkeypatch.setattr(repo, "find_endpoint", AsyncMock(return_value=updated_url))
    result = asyncio.run(
        service.mutate(
            "t", "actor", current.id, '"1"', {"url": "https://hooks.example.com/b"}
        )
    )
    assert result.destination_changed is True
    changed_hook.assert_awaited_once()
    resumed_hook.assert_not_awaited()

    monkeypatch.setattr(repo, "find_endpoint", AsyncMock(return_value=updated_resume))
    result_resume = asyncio.run(
        service.mutate("t", "actor", current.id, '"1"', {"status": "active"})
    )
    assert result_resume.resumed is True
    resumed_hook.assert_awaited_once()

    monkeypatch.setattr(
        repo,
        "lock_endpoint_with_rotation_state",
        AsyncMock(return_value=(current, True)),
    )
    with pytest.raises(EndpointError) as exc:
        asyncio.run(service.mutate("t", "actor", current.id, '"1"', None))
    assert exc.value.status == 409


def test_circuit_breaker_opens_at_threshold(monkeypatch: MonkeyPatch) -> None:
    update_mock = AsyncMock()
    monkeypatch.setattr(repo, "lock_circuit_state", AsyncMock(return_value=(False, 4)))
    monkeypatch.setattr(repo, "update_circuit_on_failure", update_mock)
    outcome = asyncio.run(
        record_endpoint_delivery_outcome(
            AsyncMock(),
            "tenant-a",
            "ep-1",
            succeeded=False,
            counts_toward_circuit=True,
            failure_threshold=5,
        )
    )
    assert outcome.circuit_open is True
    assert outcome.newly_opened is True
    assert update_mock.await_args is not None
    assert update_mock.await_args.args[3:6] == (5, True, True)


def test_emergency_revoke_previous_secret_audits_and_handles_missing(
    monkeypatch: MonkeyPatch,
) -> None:
    clear_mock = AsyncMock(return_value=True)
    audit_mock = AsyncMock()
    monkeypatch.setattr(repo, "clear_previous_secret_for_endpoint", clear_mock)
    monkeypatch.setattr(repo, "insert_endpoint_audit", audit_mock)

    assert (
        asyncio.run(
            revoke_previous_secret(FakeDB(), "tenant-a", "ep-1", "sec-ops")  # type: ignore[arg-type]
        )
        is True
    )
    clear_mock.assert_awaited_once()
    audit_mock.assert_awaited_once()
    assert audit_mock.await_args is not None
    assert audit_mock.await_args.args[4] == "revoke_previous_secret"

    clear_mock.return_value = False
    audit_mock.reset_mock()
    assert (
        asyncio.run(
            revoke_previous_secret(FakeDB(), "tenant-a", "ep-missing", "sec-ops")  # type: ignore[arg-type]
        )
        is False
    )
    audit_mock.assert_not_awaited()

    with pytest.raises(ValueError):
        asyncio.run(revoke_previous_secret(FakeDB(), "tenant-a", "ep-1", "   "))  # type: ignore[arg-type]
