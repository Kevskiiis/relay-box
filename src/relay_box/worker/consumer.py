"""Bounded Redis Streams consumer with pending recovery and graceful drain."""

import asyncio

import structlog

from relay_box.infrastructure.stream_queue import DeliveryStream, StreamJob
from relay_box.observability.telemetry import Telemetry
from relay_box.worker.processor import DeliveryWorker

logger = structlog.get_logger()


def _report_invalid_messages(
    invalid_message_ids: list[str], telemetry: Telemetry | None
) -> None:
    if not invalid_message_ids:
        return
    if telemetry is not None:
        telemetry.queue_invalid_messages.inc(len(invalid_message_ids))
    for message_id in invalid_message_ids:
        logger.error("queue_invalid_message", message_id=message_id)


async def _run_job(
    worker: DeliveryWorker, job: StreamJob, semaphore: asyncio.Semaphore
) -> None:
    try:
        await worker.process(job)
    finally:
        semaphore.release()


async def consume(
    stream: DeliveryStream,
    worker: DeliveryWorker,
    stop: asyncio.Event,
    consumer: str,
    *,
    idle_ms: int = 60000,
    poll_seconds: float = 1.0,
    batch_size: int = 16,
    concurrency: int = 8,
    shutdown_seconds: float = 15.0,
    telemetry: Telemetry | None = None,
) -> None:
    if (
        not consumer
        or idle_ms < 1
        or poll_seconds <= 0
        or not 1 <= batch_size <= 100
        or not 1 <= concurrency <= 128
    ):
        raise ValueError("invalid consumer configuration")
    await stream.initialize()
    cursor = "0-0"
    semaphore = asyncio.Semaphore(concurrency)
    inflight: set[asyncio.Task[None]] = set()

    def track(job: StreamJob) -> None:
        task = asyncio.create_task(_run_job(worker, job, semaphore))
        inflight.add(task)
        task.add_done_callback(inflight.discard)

    try:
        while not stop.is_set():
            if telemetry is not None:
                telemetry.queue_pending.set(await stream.pending_count())
            cursor, pending_batch = await stream.reclaim_batch(
                consumer, idle_ms=idle_ms, cursor=cursor, count=batch_size
            )
            _report_invalid_messages(pending_batch.invalid_message_ids, telemetry)
            for job in pending_batch.jobs:
                if stop.is_set():
                    break
                await semaphore.acquire()
                track(job)
            if stop.is_set():
                break
            fresh_batch = await stream.read_batch(consumer, count=batch_size)
            _report_invalid_messages(fresh_batch.invalid_message_ids, telemetry)
            for job in fresh_batch.jobs:
                if stop.is_set():
                    break
                await semaphore.acquire()
                track(job)
            if not pending_batch.jobs and not fresh_batch.jobs:
                try:
                    await asyncio.wait_for(stop.wait(), poll_seconds)
                except TimeoutError:
                    pass
    finally:
        if inflight:
            done, pending = await asyncio.wait(inflight, timeout=shutdown_seconds)
            if pending:
                logger.warning("worker_drain_timeout", pending_count=len(pending))
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                exc = task.exception()
                if exc is not None:
                    logger.error(
                        "worker_task_failed", exception_type=type(exc).__name__
                    )
