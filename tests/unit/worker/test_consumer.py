import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from relay_box.infrastructure.stream_queue import StreamBatch, StreamJob
from relay_box.observability.telemetry import Telemetry
from relay_box.worker.consumer import consume


@pytest.mark.anyio
async def test_consumer_bounds_concurrency_reports_invalid_and_drains() -> None:
    telemetry = Telemetry("test-worker", None)
    stop = asyncio.Event()
    active = 0
    peak = 0
    processed: list[str] = []
    started_all = asyncio.Event()

    jobs = [StreamJob(f"{i}-0", uuid4(), 1) for i in range(4)]

    async def process(job: StreamJob) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if len(processed) + active == 2:
            started_all.set()
        await asyncio.sleep(0.03)
        processed.append(job.message_id)
        active -= 1
        if len(processed) == 4:
            stop.set()

    stream = AsyncMock()
    stream.pending_count.return_value = 4
    reclaim_calls = 0
    read_calls = 0

    async def reclaim_batch(
        *_args: object, **_kwargs: object
    ) -> tuple[str, StreamBatch]:
        nonlocal reclaim_calls
        reclaim_calls += 1
        return ("0-0", StreamBatch([], ["bad-1"] if reclaim_calls == 1 else []))

    async def read_batch(*_args: object, **_kwargs: object) -> StreamBatch:
        nonlocal read_calls
        read_calls += 1
        return StreamBatch(jobs, ["bad-2"]) if read_calls == 1 else StreamBatch([], [])

    stream.reclaim_batch.side_effect = reclaim_batch
    stream.read_batch.side_effect = read_batch
    worker = AsyncMock()
    worker.process.side_effect = process

    await asyncio.wait_for(
        consume(
            stream,
            worker,
            stop,
            "consumer-1",
            concurrency=2,
            poll_seconds=0.01,
            shutdown_seconds=2.0,
            telemetry=telemetry,
        ),
        timeout=2.0,
    )
    assert sorted(processed) == ["0-0", "1-0", "2-0", "3-0"]
    assert peak <= 2
    assert telemetry.queue_invalid_messages._value.get() == 2.0
    telemetry.close()
