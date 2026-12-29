"""Outbox publishing orchestration; persistence owns atomic lease fencing."""

import asyncio

import structlog

from relay_box.infrastructure.redis import CLUSTER_FAILURES
from relay_box.infrastructure.stream_queue import DeliveryStream
from relay_box.modules.dispatcher.schemas import OutboxStore, Publication
from relay_box.observability.telemetry import Telemetry

logger = structlog.get_logger()


class Publisher:
    def __init__(
        self,
        store: OutboxStore,
        stream: DeliveryStream,
        batch_size: int = 16,
        *,
        concurrency: int = 8,
        telemetry: Telemetry | None = None,
    ) -> None:
        if not 1 <= batch_size <= 100:
            raise ValueError("batch_size must be between 1 and 100")
        if not 1 <= concurrency <= 64:
            raise ValueError("concurrency must be between 1 and 64")
        self.store = store
        self.stream = stream
        self.batch_size = batch_size
        self.concurrency = concurrency
        self.telemetry = telemetry

    async def _publish_one(
        self, publication: Publication, semaphore: asyncio.Semaphore
    ) -> None:
        async with semaphore:
            try:
                await self.stream.publish(
                    publication.delivery_id, publication.generation
                )
            except CLUSTER_FAILURES as exc:
                error_code = type(exc).__name__
                logger.warning(
                    "outbox_publish_failed",
                    delivery_id=str(publication.delivery_id),
                    generation=publication.generation,
                    error_code=error_code,
                )
                if self.telemetry is not None:
                    self.telemetry.outbox_publish.labels("failed").inc()
                    self.telemetry.dependencies.labels("redis_queue").inc()
                await self.store.failed(publication, error_code=error_code)
            else:
                confirmed = await self.store.published(publication)
                if self.telemetry is not None:
                    outcome = "published" if confirmed else "stale"
                    self.telemetry.outbox_publish.labels(outcome).inc()

    async def run_once(self) -> int:
        publications = await self.store.claim(self.batch_size)
        if not publications:
            return 0
        semaphore = asyncio.Semaphore(self.concurrency)
        await asyncio.gather(
            *(self._publish_one(publication, semaphore) for publication in publications)
        )
        return len(publications)

    async def run(self, stop: asyncio.Event, interval: float = 1.0) -> None:
        if interval <= 0:
            raise ValueError("interval must be positive")
        await self.stream.initialize()
        while not stop.is_set():
            if not await self.run_once():
                try:
                    await asyncio.wait_for(stop.wait(), interval)
                except TimeoutError:
                    pass
