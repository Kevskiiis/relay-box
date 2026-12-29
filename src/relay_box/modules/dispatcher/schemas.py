"""Typed contracts for the durable outbox dispatcher module."""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from psycopg import AsyncConnection

from relay_box.infrastructure.database import Row


@dataclass(frozen=True, slots=True)
class Publication:
    delivery_id: UUID
    generation: int
    token: UUID


@dataclass(frozen=True, slots=True)
class OutboxBacklogStats:
    pending_count: int
    oldest_eligible_age_seconds: float


EligibilityChecker = Callable[
    [AsyncConnection[Row], Sequence[tuple[UUID, int]], bool],
    Awaitable[set[tuple[UUID, int]]],
]


class OutboxStore(Protocol):
    async def claim(self, limit: int) -> list[Publication]:
        """Lease due rows using SKIP LOCKED, committing before returning."""
        ...

    async def published(self, publication: Publication) -> bool:
        """Mark published only if the lease token and generation still match."""
        ...

    async def failed(
        self, publication: Publication, *, error_code: str = "publish_failed"
    ) -> None:
        """Fence and reschedule an unsuccessful publication with backoff."""
        ...
