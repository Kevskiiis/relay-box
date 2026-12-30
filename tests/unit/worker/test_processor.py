import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from relay_box.infrastructure.stream_queue import StreamJob
from relay_box.worker.processor import DeliveryClaim, DeliveryWorker
from relay_box.worker.transport import DeliveryResponse, DestinationDenied


@pytest.mark.anyio
async def test_ack_only_after_committed_outcome() -> None:
    job = StreamJob("1-0", uuid4(), 1)
    claim = DeliveryClaim(
        job.delivery_id, 1, uuid4(), "https://example.com", b"{}", b"secret"
    )
    store = AsyncMock()
    store.claim.return_value = ("claimed", claim)
    store.complete.return_value = False
    stream = AsyncMock()
    transport = AsyncMock()
    transport.send.return_value = DeliveryResponse(503, b"error")
    worker = DeliveryWorker(store, stream, transport)
    await worker.process(job)
    assert store.complete.await_args is not None
    assert store.complete.await_args.args[1].kind == "retry"
    assert store.complete.await_args.args[1].latency_ms is not None
    stream.acknowledge.assert_not_awaited()
    store.complete.return_value = True
    await worker.process(job)
    stream.acknowledge.assert_awaited_once_with("1-0")


@pytest.mark.anyio
async def test_busy_is_not_acknowledged_and_stale_deferred_changed_are() -> None:
    job = StreamJob("1-0", uuid4(), 1)
    store, stream, transport = AsyncMock(), AsyncMock(), AsyncMock()
    worker = DeliveryWorker(store, stream, transport)

    store.claim.return_value = ("busy", None)
    await worker.process(job)
    stream.acknowledge.assert_not_awaited()

    for terminal_state in ("stale", "deferred", "destination_changed"):
        stream.acknowledge.reset_mock()
        store.claim.return_value = (terminal_state, None)
        await worker.process(job)
        stream.acknowledge.assert_awaited_once_with("1-0")
    transport.send.assert_not_awaited()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status_code", "expected_kind"),
    [
        (200, "success"),
        (204, "success"),
        (408, "retry"),
        (429, "retry"),
        (500, "retry"),
        (503, "retry"),
        (400, "permanent"),
        (404, "permanent"),
        (410, "permanent"),
    ],
)
async def test_outcome_classification_and_snippet_cap(
    status_code: int, expected_kind: str
) -> None:
    job = StreamJob("2-0", uuid4(), 1)
    claim = DeliveryClaim(
        job.delivery_id, 1, uuid4(), "https://example.com", b"{}", b"secret"
    )
    store, stream, transport = AsyncMock(), AsyncMock(), AsyncMock()
    store.claim.return_value = ("claimed", claim)
    store.complete.return_value = True
    transport.send.return_value = DeliveryResponse(status_code, b"a" * 4096)
    await DeliveryWorker(store, stream, transport).process(job)
    assert store.complete.await_args is not None
    outcome = store.complete.await_args.args[1]
    assert outcome.kind == expected_kind
    assert outcome.status == status_code
    assert len(outcome.snippet) == 2048
    stream.acknowledge.assert_awaited_once_with("2-0")


@pytest.mark.anyio
async def test_destination_denied_is_permanent_and_lease_renews() -> None:
    job = StreamJob("3-0", uuid4(), 1)
    claim = DeliveryClaim(
        job.delivery_id, 1, uuid4(), "https://example.com", b"{}", b"secret"
    )
    store, stream, transport = AsyncMock(), AsyncMock(), AsyncMock()
    store.claim.return_value = ("claimed", claim)
    store.renew.return_value = True
    store.complete.return_value = True

    async def slow_send(*_args: object, **_kwargs: object) -> DeliveryResponse:
        await asyncio.sleep(0.05)
        raise DestinationDenied("blocked")

    transport.send.side_effect = slow_send
    worker = DeliveryWorker(
        store,
        stream,
        transport,
        lease_renew_seconds=0.015,
        max_lease_seconds=1.0,
    )
    await worker.process(job)
    assert store.renew.await_count >= 1
    assert store.complete.await_args is not None
    assert store.complete.await_args.args[1].kind == "permanent"
    stream.acknowledge.assert_awaited_once_with("3-0")


@pytest.mark.anyio
async def test_duplicate_after_lost_lease_does_not_ack_stale_worker() -> None:
    job = StreamJob("4-0", uuid4(), 1)
    stale_claim = DeliveryClaim(
        job.delivery_id, 1, uuid4(), "https://example.com", b"{}", b"secret"
    )
    store, stream, transport = AsyncMock(), AsyncMock(), AsyncMock()
    store.claim.return_value = ("claimed", stale_claim)
    # Simulates another worker reclaiming & advancing generation before commit.
    store.complete.return_value = False
    transport.send.return_value = DeliveryResponse(200, b"ok")
    await DeliveryWorker(store, stream, transport).process(job)
    stream.acknowledge.assert_not_awaited()
