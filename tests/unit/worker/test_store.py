import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

from pytest import MonkeyPatch

from relay_box.core.security import SecretCipher
from relay_box.infrastructure.stream_queue import StreamJob
from relay_box.modules.deliveries import DeliveryClaimRow
from relay_box.modules.endpoints import EndpointDeliveryCredentials
from relay_box.modules.events import EventDeliveryPayload
from relay_box.worker import store as worker_store_module
from relay_box.worker.store import PostgresDeliveries


class FakeDB:
    def transaction(self) -> AsyncMock:
        cm = AsyncMock()
        cm.__aenter__.return_value = AsyncMock()
        cm.__aexit__.return_value = None
        return cm


def _delivery_row(
    *,
    generation: int = 1,
    state: str = "pending",
    revision: int = 1,
    has_active_claim: bool = False,
    is_due: bool = True,
) -> DeliveryClaimRow:
    return DeliveryClaimRow(
        delivery_id=uuid4(),
        tenant_id="tenant-a",
        event_id="evt-1",
        endpoint_id="ep-1",
        generation=generation,
        state=state,  # type: ignore[arg-type]
        destination_url="https://hooks.example.com/hook",
        destination_revision=revision,
        has_active_claim=has_active_claim,
        is_due=is_due,
        next_attempt_at=datetime.now(UTC) + timedelta(seconds=30 if not is_due else -1),
    )


def _store() -> PostgresDeliveries:
    cipher = SecretCipher({"v1": b"k" * 32}, "v1")
    return PostgresDeliveries(
        FakeDB(),  # type: ignore[arg-type]
        cipher,
        per_tenant_concurrency=2,
        per_destination_concurrency=1,
    )


def test_claim_returns_stale_busy_deferred_and_destination_changed(
    monkeypatch: MonkeyPatch,
) -> None:
    store = _store()
    row = _delivery_row()
    job = StreamJob("1-0", row.delivery_id, 1)

    # Stale generation
    monkeypatch.setattr(
        worker_store_module,
        "lock_delivery_for_worker",
        AsyncMock(return_value=_delivery_row(generation=2)),
    )
    assert asyncio.run(store.claim(job)) == ("stale", None)

    # Already claimed
    monkeypatch.setattr(
        worker_store_module,
        "lock_delivery_for_worker",
        AsyncMock(return_value=_delivery_row(has_active_claim=True)),
    )
    assert asyncio.run(store.claim(job)) == ("busy", None)

    # Not yet due -> reschedules outbox & returns deferred
    reschedule_mock = AsyncMock()
    monkeypatch.setattr(worker_store_module, "reschedule_outbox_entry", reschedule_mock)
    monkeypatch.setattr(
        worker_store_module,
        "lock_delivery_for_worker",
        AsyncMock(return_value=_delivery_row(is_due=False)),
    )
    assert asyncio.run(store.claim(job)) == ("deferred", None)
    reschedule_mock.assert_awaited_once()

    # Destination revision mismatch -> settles terminal & returns destination_changed
    settle_mock = AsyncMock(return_value=True)
    monkeypatch.setattr(
        worker_store_module, "settle_destination_changed_delivery", settle_mock
    )
    monkeypatch.setattr(
        worker_store_module, "lock_delivery_for_worker", AsyncMock(return_value=row)
    )
    monkeypatch.setattr(
        worker_store_module,
        "get_endpoint_for_delivery_claim",
        AsyncMock(
            return_value=EndpointDeliveryCredentials("ep-1", "active", False, 2, b"s")
        ),
    )
    assert asyncio.run(store.claim(job)) == ("destination_changed", None)
    settle_mock.assert_awaited_once()


def test_claim_enforces_fairness_and_builds_signed_payload(
    monkeypatch: MonkeyPatch,
) -> None:
    store = _store()
    row = _delivery_row()
    job = StreamJob("2-0", row.delivery_id, 1)
    monkeypatch.setattr(
        worker_store_module, "lock_delivery_for_worker", AsyncMock(return_value=row)
    )
    monkeypatch.setattr(
        worker_store_module,
        "get_endpoint_for_delivery_claim",
        AsyncMock(
            return_value=EndpointDeliveryCredentials("ep-1", "active", False, 1, b"sec")
        ),
    )
    monkeypatch.setattr(
        worker_store_module,
        "count_active_claims_for_fairness",
        AsyncMock(return_value=(1, 1)),  # endpoint cap = 1 reached
    )
    assert asyncio.run(store.claim(job)) == ("busy", None)

    assign_mock = AsyncMock()
    monkeypatch.setattr(worker_store_module, "assign_delivery_lease", assign_mock)
    monkeypatch.setattr(
        worker_store_module,
        "count_active_claims_for_fairness",
        AsyncMock(return_value=(0, 0)),
    )
    monkeypatch.setattr(
        worker_store_module,
        "get_event_for_delivery",
        AsyncMock(
            return_value=EventDeliveryPayload("evt-1", "order.created", {"a": 1})
        ),
    )
    state, claim = asyncio.run(store.claim(job))
    assert state == "claimed" and claim is not None
    assert claim.body == b'{"id":"evt-1","type":"order.created","data":{"a":1}}'
    assert claim.secret == b"sec"
    assign_mock.assert_awaited_once()
