import asyncio
from typing import Any
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError

from relay_box.infrastructure.stream_queue import DeliveryStream, InvalidMessage


class FakeRedis:
    def __init__(self) -> None:
        self.entries: list[tuple[str, dict[str, str]]] = []

    async def xgroup_create(self, *args: Any, **kwargs: Any) -> None:
        raise ResponseError("BUSYGROUP Consumer Group name already exists")

    async def xadd(self, key: str, fields: dict[str, str]) -> str:
        self.entries.append(("1-0", fields))
        return "1-0"

    async def xreadgroup(self, *args: Any, **kwargs: Any) -> list[Any]:
        return [("stream", list(self.entries))]

    async def xautoclaim(self, *args: Any, **kwargs: Any) -> list[Any]:
        return ["0-0", list(self.entries), []]

    async def xpending(self, *args: Any) -> dict[str, Any]:
        return {
            "pending": len(self.entries),
            "min": self.entries[0][0] if self.entries else None,
        }

    async def xtrim(self, *args: Any, **kwargs: Any) -> int:
        return 3

    async def xack(self, *args: Any) -> int:
        return 1


class FakeCluster:
    def __init__(self) -> None:
        self.client = FakeRedis()


def test_stream_round_trip_and_reclaim() -> None:
    async def check() -> None:
        cluster = FakeCluster()
        queue = DeliveryStream(cluster)  # type: ignore[arg-type]
        job_id = uuid4()
        await queue.initialize()
        assert await queue.publish(job_id, 1) == "1-0"
        job = (await queue.read("worker"))[0]
        assert job.delivery_id == job_id and job.generation == 1
        assert await queue.pending_count() == 1
        cursor, reclaimed = await queue.reclaim("replacement", idle_ms=1000)
        assert cursor == "0-0" and reclaimed == [job]
        assert await queue.acknowledge(job.message_id)
        cluster.client.entries = [
            ("2-0", {"v": "2", "delivery_id": str(job_id), "generation": "1"})
        ]
        with pytest.raises(InvalidMessage):
            await queue.read("worker")

    asyncio.run(check())


def test_stream_batch_isolates_invalid_messages() -> None:
    async def check() -> None:
        cluster = FakeCluster()
        queue = DeliveryStream(cluster)  # type: ignore[arg-type]
        valid_id = uuid4()
        cluster.client.entries = [
            ("1-0", {"v": "1", "delivery_id": str(valid_id), "generation": "2"}),
            ("2-0", {"v": "99", "delivery_id": str(uuid4()), "generation": "1"}),
            ("3-0", {"v": "1", "delivery_id": "not-a-uuid", "generation": "1"}),
        ]
        batch = await queue.read_batch("worker", count=10)
        assert len(batch.jobs) == 1
        assert batch.jobs[0].delivery_id == valid_id
        assert batch.invalid_message_ids == ["2-0", "3-0"]

        cursor, reclaim_batch = await queue.reclaim_batch(
            "replacement", idle_ms=1000, count=10
        )
        assert cursor == "0-0"
        assert len(reclaim_batch.jobs) == 1
        assert reclaim_batch.invalid_message_ids == ["2-0", "3-0"]

    asyncio.run(check())


def test_trim_consumed_before_refuses_when_pending_entries_exist() -> None:
    async def check() -> None:
        cluster = FakeCluster()
        queue = DeliveryStream(cluster)  # type: ignore[arg-type]
        cluster.client.entries = [
            ("1-0", {"v": "1", "delivery_id": str(uuid4()), "generation": "1"})
        ]
        assert await queue.min_pending_message_id() == "1-0"
        assert await queue.trim_consumed_before(100) == 0

        cluster.client.entries = []
        assert await queue.min_pending_message_id() is None
        assert await queue.trim_consumed_before(100) == 3

    asyncio.run(check())
