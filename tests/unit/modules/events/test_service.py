import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pytest import MonkeyPatch

from relay_box.core.validation import reject_duplicate_json_keys
from relay_box.modules.endpoints import EndpointMatch
from relay_box.modules.events import (
    BacklogFull,
    EventConflict,
    EventService,
    fingerprint,
)
from relay_box.modules.events import repository as repo
from relay_box.modules.events import service as event_service_module


class FakeDB:
    def transaction(self) -> AsyncMock:
        cm = AsyncMock()
        cm.__aenter__.return_value = AsyncMock()
        cm.__aexit__.return_value = None
        return cm


def test_fingerprint_ignores_object_order_but_preserves_array_order() -> None:
    assert fingerprint("order.created", {"a": 1, "b": [1, 2]}) == fingerprint(
        "order.created", {"b": [1, 2], "a": 1}
    )
    assert fingerprint("order.created", {"b": [1, 2]}) != fingerprint(
        "order.created", {"b": [2, 1]}
    )


def test_duplicate_keys_and_nonfinite_numbers_are_rejected() -> None:
    with pytest.raises(ValueError):
        reject_duplicate_json_keys([("x", 1), ("x", 2)])
    with pytest.raises(ValueError):
        fingerprint("event", {"value": float("inf")})


def test_accept_checks_idempotency_before_backlog_limit(
    monkeypatch: MonkeyPatch,
) -> None:
    digest = fingerprint("order.created", {"n": 1})
    monkeypatch.setattr(repo, "acquire_tenant_ingest_lock", AsyncMock())
    monkeypatch.setattr(
        repo,
        "find_event_by_idempotency_key",
        AsyncMock(return_value=("evt-1", digest, 2)),
    )
    backlog_mock = AsyncMock(return_value=999999)
    monkeypatch.setattr(event_service_module, "count_active_backlog", backlog_mock)

    svc = EventService(FakeDB(), backlog_limit=1)  # type: ignore[arg-type]
    accepted = asyncio.run(svc.accept("tenant-a", "k1", "order.created", {"n": 1}))
    assert accepted.event_id == "evt-1"
    assert accepted.queued_deliveries == 2
    assert accepted.created is False
    backlog_mock.assert_not_awaited()

    with pytest.raises(EventConflict):
        asyncio.run(svc.accept("tenant-a", "k1", "order.created", {"n": 2}))


def test_accept_zero_subscriptions_and_backlog_full(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(repo, "acquire_tenant_ingest_lock", AsyncMock())
    monkeypatch.setattr(
        repo, "find_event_by_idempotency_key", AsyncMock(return_value=None)
    )
    insert_event = AsyncMock()
    monkeypatch.setattr(repo, "insert_event", insert_event)
    create_delivery = AsyncMock(return_value=str(uuid4()))
    enqueue = AsyncMock()
    monkeypatch.setattr(
        event_service_module, "create_planned_delivery", create_delivery
    )
    monkeypatch.setattr(event_service_module, "enqueue_outbox_intent", enqueue)
    monkeypatch.setattr(
        event_service_module, "count_active_backlog", AsyncMock(return_value=0)
    )
    monkeypatch.setattr(
        event_service_module,
        "list_matching_active_endpoints",
        AsyncMock(return_value=[]),
    )

    svc = EventService(FakeDB(), backlog_limit=1)  # type: ignore[arg-type]
    zero = asyncio.run(svc.accept("tenant-a", "k0", "order.created", {}))
    assert zero.created is True and zero.queued_deliveries == 0
    insert_event.assert_awaited_once()
    create_delivery.assert_not_awaited()
    enqueue.assert_not_awaited()

    monkeypatch.setattr(
        event_service_module,
        "list_matching_active_endpoints",
        AsyncMock(
            return_value=[
                EndpointMatch("ep-1", "https://a.example", 1),
                EndpointMatch("ep-2", "https://b.example", 1),
            ]
        ),
    )
    with pytest.raises(BacklogFull):
        asyncio.run(svc.accept("tenant-a", "k2", "order.created", {}))
