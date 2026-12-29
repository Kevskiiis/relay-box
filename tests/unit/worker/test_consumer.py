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
    stream.reclaim_batch.return_value = ("0-0", StreamBatch([], ["bad-1"]))
    stream.read_batch.side_effect = [
        StreamBatch(jobs, ["bad-2"]),
        StreamBatch([], []),
        StreamBatch([], []),
    ]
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
