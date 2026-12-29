"""Typed contracts for delivery history, replay, and fenced execution state."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

DeliveryState = Literal["pending", "retrying", "delivered", "dead_letter"]
BlockerReason = Literal["destination_changed", "paused", "circuit_open"]
AttemptOutcome = Literal["success", "retry", "permanent", "destination_changed"]


class DeliveryError(Exception):
    def __init__(self, status: int, message: str | None = None) -> None:
        super().__init__(message or f"delivery error {status}")
        self.status = status


@dataclass(frozen=True, slots=True)
class DeliveryView:
    id: str
    event_id: str
    endpoint_id: str
    state: DeliveryState
    generation: int
    attempt_count: int
    generation_attempt_count: int
    next_attempt_at: datetime
    last_outcome: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    blocker: BlockerReason | None


@dataclass(frozen=True, slots=True)
class DeliveryPage:
    items: list[DeliveryView]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class DeliveryAttemptView:
    attempt_number: int
    generation: int
    outcome: str
    http_status: int | None
    latency_ms: int | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class DeliveryAttemptPage:
    items: list[DeliveryAttemptView]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class ReplayResult:
    delivery_id: str
    generation: int
    created: bool


@dataclass(frozen=True, slots=True)
class DeliveryClaimRow:
    delivery_id: UUID
    tenant_id: str
    event_id: str
    endpoint_id: str
    generation: int
    state: DeliveryState
    destination_url: str
    destination_revision: int
    has_active_claim: bool
    is_due: bool
    next_attempt_at: datetime


@dataclass(frozen=True, slots=True)
class DeliveryCompletionResult:
    committed: bool
    tenant_id: str | None = None
    endpoint_id: str | None = None
    retried: bool = False
    new_state: DeliveryState | None = None
