import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pytest import MonkeyPatch

from relay_box.modules.deliveries import (
    DeliveryError,
    DeliveryService,
    complete_delivery_attempt,
    compute_blocker,
    compute_retry_delay_seconds,
)
from relay_box.modules.deliveries import service as delivery_service_module
from relay_box.modules.endpoints import EndpointHealth


class FakeDB:
    def transaction(self) -> AsyncMock:
        cm = AsyncMock()
        cm.__aenter__.return_value = AsyncMock()
        cm.__aexit__.return_value = None
        return cm


def test_blocker_derivation_precedence() -> None:
    assert compute_blocker(1, 2, "active", False) == "destination_changed"
    assert compute_blocker(1, 1, "paused", True) == "paused"
    assert compute_blocker(1, 1, "active", True) == "circuit_open"
    assert compute_blocker(1, 1, "active", False) is None


def test_retry_backoff_grows_within_bounds() -> None:
    low = compute_retry_delay_seconds(1, base_seconds=2.0, max_seconds=60.0)
    assert 2.0 <= low <= 4.0
    capped = compute_retry_delay_seconds(20, base_seconds=2.0, max_seconds=60.0)
    assert 30.0 <= capped <= 60.0


def test_replay_idempotency_checked_before_eligibility_and_blocks_invalid_states(
    monkeypatch: MonkeyPatch,
) -> None:
    repo = delivery_service_module.repository
    svc = DeliveryService(FakeDB(), b"k" * 32)  # type: ignore[arg-type]
    monkeypatch.setattr(repo, "acquire_replay_lock", AsyncMock())
    monkeypatch.setattr(repo, "apply_delivery_replay", AsyncMock())
    enqueue_mock = AsyncMock()
    monkeypatch.setattr(delivery_service_module, "enqueue_outbox_intent", enqueue_mock)

    # Existing replay key wins even when delivery is already pending!
    monkeypatch.setattr(
        repo,
        "lock_delivery_for_replay",
        AsyncMock(return_value=("d-1", "ep-1", 1, "pending", 2, "retry")),
    )
    monkeypatch.setattr(repo, "find_replay_key", AsyncMock(return_value=2))
    existing = asyncio.run(svc.replay("tenant-a", "cred-1", "d-1", "op-1"))
    assert existing.created is False and existing.generation == 2
    enqueue_mock.assert_not_awaited()

    # Non-replayable states -> 409
    monkeypatch.setattr(repo, "find_replay_key", AsyncMock(return_value=None))
    for bad_state, last_outcome in (
        ("pending", "retry"),
        ("retrying", "retry"),
        ("delivered", "success"),
        ("dead_letter", "destination_changed"),
    ):
        monkeypatch.setattr(
            repo,
            "lock_delivery_for_replay",
            AsyncMock(return_value=("d-1", "ep-1", 1, bad_state, 2, last_outcome)),
        )
        with pytest.raises(DeliveryError) as exc:
            asyncio.run(svc.replay("tenant-a", "cred-1", "d-1", "op-2"))
        assert exc.value.status == 409

    # Valid dead_letter with active endpoint -> increments generation & enqueues outbox
    monkeypatch.setattr(
        repo,
        "lock_delivery_for_replay",
        AsyncMock(return_value=("d-1", "ep-1", 1, "dead_letter", 2, "retry")),
    )
    monkeypatch.setattr(
        delivery_service_module,
        "get_endpoint_health_map",
        AsyncMock(
            return_value={
                "ep-1": EndpointHealth("ep-1", "active", False, 1)
            }
        ),
    )
    replayed = asyncio.run(svc.replay("tenant-a", "cred-1", "d-1", "op-3"))
    assert replayed.created is True and replayed.generation == 3
    enqueue_mock.assert_awaited_once()


def test_complete_delivery_attempt_retries_then_dead_letters(
    monkeypatch: MonkeyPatch,
) -> None:
    repo = delivery_service_module.repository
    delivery_id, token = uuid4(), uuid4()
    record_mock = AsyncMock(return_value=None)
    enqueue_mock = AsyncMock()
    monkeypatch.setattr(repo, "record_attempt_and_update_delivery", record_mock)
    monkeypatch.setattr(delivery_service_module, "enqueue_outbox_intent", enqueue_mock)

    # Retry budget remaining (attempt 1 of 3)
    monkeypatch.setattr(
        repo, "lock_claimed_delivery", AsyncMock(return_value=("t", "ep", 0, 0))
    )
    r1 = asyncio.run(
        complete_delivery_attempt(
            AsyncMock(),
            delivery_id,
            1,
            token,
            outcome_kind="retry",
            http_status=503,
            latency_ms=10,
            response_snippet=b"err",
            max_attempts=3,
        )
    )
    assert r1.committed is True and r1.retried is True and r1.new_state == "retrying"
    enqueue_mock.assert_awaited_once()

    # Budget exhausted (attempt 3 of 3) -> dead_letter, no outbox enqueue
    enqueue_mock.reset_mock()
    monkeypatch.setattr(
        repo, "lock_claimed_delivery", AsyncMock(return_value=("t", "ep", 2, 2))
    )
    r2 = asyncio.run(
        complete_delivery_attempt(
            AsyncMock(),
            delivery_id,
            3,
            token,
            outcome_kind="retry",
            http_status=503,
            latency_ms=10,
            response_snippet=b"err",
            max_attempts=3,
        )
    )
    assert r2.committed is True and r2.retried is False and r2.new_state == "dead_letter"
    enqueue_mock.assert_not_awaited()
