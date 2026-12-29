"""Typed contracts for endpoint configuration, health, and signing secret material."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from psycopg import AsyncConnection

from relay_box.infrastructure.database import Row

EndpointStatus = Literal["active", "paused"]

DestinationChangedHook = Callable[
    [AsyncConnection[Row], str, str, int], Awaitable[int]
]
EndpointResumedHook = Callable[[AsyncConnection[Row], str, str, int], Awaitable[int]]


class EndpointError(Exception):
    def __init__(self, status: int, message: str | None = None) -> None:
        super().__init__(message or f"endpoint error {status}")
        self.status = status


@dataclass(frozen=True, slots=True)
class EndpointView:
    id: str
    url: str
    events: list[str]
    status: EndpointStatus
    circuit_open: bool
    destination_revision: int
    version: int
    created_at: datetime
    updated_at: datetime

    @property
    def etag(self) -> str:
        return f'"{self.version}"'


@dataclass(frozen=True, slots=True)
class EndpointPage:
    items: list[EndpointView]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class EndpointMutationResult:
    endpoint: EndpointView
    signing_secret: str | None = None
    destination_changed: bool = False
    resumed: bool = False


@dataclass(frozen=True, slots=True)
class EndpointMatch:
    id: str
    url: str
    destination_revision: int


@dataclass(frozen=True, slots=True)
class EndpointHealth:
    id: str
    status: EndpointStatus
    circuit_open: bool
    destination_revision: int


@dataclass(frozen=True, slots=True)
class EndpointDeliveryCredentials:
    id: str
    status: EndpointStatus
    circuit_open: bool
    destination_revision: int
    secret: bytes
    previous_secret: bytes | None = None
    grace_until: datetime | None = None


@dataclass(frozen=True, slots=True)
class CircuitUpdateResult:
    circuit_open: bool
    newly_opened: bool
