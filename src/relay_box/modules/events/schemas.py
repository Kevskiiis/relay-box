"""Typed contracts for event acceptance and immutable delivery payloads."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any


class EventConflict(Exception):
    """An idempotency key was reused for different content."""


class BacklogFull(Exception):
    """The tenant's delivery admission limit would be exceeded."""


@dataclass(frozen=True, slots=True)
class AcceptedEvent:
    event_id: str
    queued_deliveries: int
    created: bool


@dataclass(frozen=True, slots=True)
class EventMetadata:
    event_id: str
    event_type: str
    queued_deliveries: int
    created_at: datetime


@dataclass(frozen=True, slots=True)
class EventDeliveryPayload:
    event_id: str
    event_type: str
    payload: dict[str, Any]
