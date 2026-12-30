"""Redis Cluster stream queue for versioned delivery identifiers.

The stream and consumer group are persistent Redis state. PostgreSQL remains
responsible for accepted work and eventual reconciliation.
"""

from dataclasses import dataclass
from typing import cast
from uuid import UUID

from redis.exceptions import ResponseError

from relay_box.infrastructure.redis import Cluster

STREAM = "relay-box:{deliveries}:jobs"
GROUP = "relay-box-delivery-workers-v1"
SUPPORTED_SCHEMA_VERSION = "1"


@dataclass(frozen=True, slots=True)
class StreamJob:
    message_id: str
    delivery_id: UUID
    generation: int


@dataclass(frozen=True, slots=True)
class StreamBatch:
    jobs: list[StreamJob]
    invalid_message_ids: list[str]


class InvalidMessage(ValueError):
    """The queue contains a message that the current consumer cannot process."""


class DeliveryStream:
    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster

    async def initialize(self) -> None:
        try:
            await self.cluster.client.xgroup_create(
                STREAM, GROUP, id="0", mkstream=True
            )
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise

    async def publish(self, delivery_id: UUID, generation: int) -> str:
        if generation < 1:
            raise ValueError("generation must be positive")
        result = await self.cluster.client.xadd(
            STREAM,
            {
                "v": SUPPORTED_SCHEMA_VERSION,
                "delivery_id": str(delivery_id),
                "generation": str(generation),
            },
        )
        return cast("str", result)

    @staticmethod
    def _decode(message_id: str, fields: dict[str, str]) -> StreamJob:
        try:
            if (
                fields.keys() != {"v", "delivery_id", "generation"}
                or fields["v"] != SUPPORTED_SCHEMA_VERSION
            ):
                raise ValueError("unsupported job schema")
            delivery_id = UUID(fields["delivery_id"])
            generation = int(fields["generation"])
            if generation < 1:
                raise ValueError("invalid generation")
            return StreamJob(message_id, delivery_id, generation)
        except (ValueError, KeyError, TypeError) as exc:
            raise InvalidMessage(f"invalid queue message {message_id}") from exc

    @classmethod
    def _decode_batch(cls, messages: list[tuple[str, dict[str, str]]]) -> StreamBatch:
        jobs: list[StreamJob] = []
        invalid_ids: list[str] = []
        for message_id, fields in messages:
            try:
                jobs.append(cls._decode(message_id, fields))
            except InvalidMessage:
                invalid_ids.append(message_id)
        return StreamBatch(jobs=jobs, invalid_message_ids=invalid_ids)

    async def read(self, consumer: str, *, count: int = 1) -> list[StreamJob]:
        if not 1 <= count <= 100:
            raise ValueError("count must be between 1 and 100")
        response = cast(
            "list[tuple[str, list[tuple[str, dict[str, str]]]]]",
            await self.cluster.client.xreadgroup(
                GROUP, consumer, {STREAM: ">"}, count=count
            ),
        )
        return [
            self._decode(message_id, fields)
            for _stream, messages in response
            for message_id, fields in messages
        ]

    async def read_batch(self, consumer: str, *, count: int = 1) -> StreamBatch:
        """Read new messages while isolating unsupported/malformed versions visibly."""
        if not 1 <= count <= 100:
            raise ValueError("count must be between 1 and 100")
        response = cast(
            "list[tuple[str, list[tuple[str, dict[str, str]]]]]",
            await self.cluster.client.xreadgroup(
                GROUP, consumer, {STREAM: ">"}, count=count
            ),
        )
        messages = [item for _stream, group in response for item in group]
        return self._decode_batch(messages)

    async def reclaim(
        self, consumer: str, *, idle_ms: int, cursor: str = "0-0", count: int = 1
    ) -> tuple[str, list[StreamJob]]:
        if idle_ms < 1 or not 1 <= count <= 100:
            raise ValueError(
                "idle_ms must be positive and count must be between 1 and 100"
            )
        response = await self.cluster.client.xautoclaim(
            STREAM, GROUP, consumer, idle_ms, cursor, count=count
        )
        next_cursor, messages = response[0], response[1]
        return next_cursor, [
            self._decode(message_id, fields) for message_id, fields in messages
        ]

    async def reclaim_batch(
        self, consumer: str, *, idle_ms: int, cursor: str = "0-0", count: int = 1
    ) -> tuple[str, StreamBatch]:
        """Reclaim idle pending messages while isolating unsupported/malformed versions."""
        if idle_ms < 1 or not 1 <= count <= 100:
            raise ValueError(
                "idle_ms must be positive and count must be between 1 and 100"
            )
        response = await self.cluster.client.xautoclaim(
            STREAM, GROUP, consumer, idle_ms, cursor, count=count
        )
        next_cursor, messages = response[0], response[1]
        return next_cursor, self._decode_batch(messages)

    async def pending_count(self) -> int:
        """Return total pending unacknowledged messages for the delivery consumer group."""
        summary = await self.cluster.client.xpending(STREAM, GROUP)
        if isinstance(summary, dict):
            return int(summary.get("pending", 0))
        if isinstance(summary, (list, tuple)) and summary:
            return int(summary[0])
        return 0

    async def min_pending_message_id(self) -> str | None:
        """Return the oldest unacknowledged PEL message ID, or None when empty."""
        summary = await self.cluster.client.xpending(STREAM, GROUP)
        if isinstance(summary, dict):
            min_id = summary.get("min")
            return str(min_id) if min_id is not None else None
        if isinstance(summary, (list, tuple)) and len(summary) >= 2 and summary[1]:
            return str(summary[1])
        return None

    async def trim_consumed_before(self, max_len: int) -> int:
        """Safely trim old entries without discarding any unacknowledged PEL message.

        Returns 0 (refusing to trim) whenever the consumer group has pending entries
        so in-flight or poisoned messages are never silently dropped.
        """
        if max_len < 1:
            raise ValueError("max_len must be positive")
        if await self.min_pending_message_id() is not None:
            return 0
        trimmed = await self.cluster.client.xtrim(
            STREAM, maxlen=max_len, approximate=True
        )
        return int(trimmed)

    async def acknowledge(self, message_id: str) -> bool:
        return bool(await self.cluster.client.xack(STREAM, GROUP, message_id))
