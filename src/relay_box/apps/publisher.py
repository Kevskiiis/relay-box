"""Outbox publisher process entrypoint."""

import asyncio
import signal
from collections.abc import Sequence
from contextlib import AsyncExitStack
from time import monotonic
from uuid import UUID

import structlog
from prometheus_client import start_http_server
from psycopg import AsyncConnection
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout, TooManyRequests

from relay_box.config.settings import WorkerRuntimeSettings
from relay_box.infrastructure.database import Database, Row
from relay_box.infrastructure.redis import CLUSTER_FAILURES, Cluster
from relay_box.infrastructure.stream_queue import DeliveryStream
from relay_box.modules.deliveries import (
    get_eligible_outbox_deliveries,
    settle_stale_destination_deliveries,
)
from relay_box.modules.dispatcher import PostgresOutbox, Publisher
from relay_box.modules.endpoints import purge_expired_previous_secrets
from relay_box.observability.logging import configure_logging
from relay_box.observability.telemetry import Telemetry

_TRANSIENT_ERRORS = (*CLUSTER_FAILURES, DatabaseError, PoolTimeout, TooManyRequests)


async def _check_eligibility(
    connection: AsyncConnection[Row],
    candidates: Sequence[tuple[UUID, int]],
    require_due: bool,
) -> set[tuple[UUID, int]]:
    return await get_eligible_outbox_deliveries(
        connection, candidates, require_due=require_due
    )


async def run() -> None:
    settings = WorkerRuntimeSettings()
    configure_logging(settings.observability.log_level)
    logger = structlog.get_logger()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    dispatcher_cfg = settings.dispatcher

    async with AsyncExitStack() as stack:
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
            stack.callback(loop.remove_signal_handler, sig)
        endpoint = settings.observability.otlp_endpoint
        telemetry = Telemetry("publisher", str(endpoint) if endpoint else None)
        stack.push_async_callback(telemetry.aclose)

        database = Database(settings.database, telemetry)
        stack.push_async_callback(database.close)
        await database.open(wait=False)

        cluster = Cluster(settings.redis)
        stack.push_async_callback(cluster.close)
        stream = DeliveryStream(cluster)

        if dispatcher_cfg.metrics_loopback_port:
            server, thread = start_http_server(
                dispatcher_cfg.metrics_loopback_port,
                addr="127.0.0.1",
                registry=telemetry.registry,
            )
            stack.push_async_callback(asyncio.to_thread, thread.join, 2)
            stack.callback(server.server_close)
            stack.push_async_callback(asyncio.to_thread, server.shutdown)

        store = PostgresOutbox(
            database,
            lease_seconds=dispatcher_cfg.lease_seconds,
            eligibility_checker=_check_eligibility,
            retry_base_seconds=dispatcher_cfg.retry_base_seconds,
            retry_max_seconds=dispatcher_cfg.retry_max_seconds,
            reconcile_after_seconds=dispatcher_cfg.reconcile_after_seconds,
            reconcile_cooldown_seconds=dispatcher_cfg.reconcile_cooldown_seconds,
        )
        publisher = Publisher(
            store,
            stream,
            batch_size=dispatcher_cfg.batch_size,
            concurrency=dispatcher_cfg.concurrency,
            telemetry=telemetry,
        )

        initialized = False
        last_reconcile = 0.0
        while not stop.is_set():
            try:
                if not initialized:
                    await stream.initialize()
                    initialized = True
                now = monotonic()
                if (now - last_reconcile) >= dispatcher_cfg.reconcile_cooldown_seconds:
                    recovered = await store.reconcile(
                        limit=dispatcher_cfg.reconcile_batch_size
                    )
                    if recovered:
                        telemetry.outbox_reconciled.inc(recovered)
                    await purge_expired_previous_secrets(
                        database, limit=dispatcher_cfg.secret_purge_batch_size
                    )
                    await settle_stale_destination_deliveries(
                        database, limit=settings.delivery.url_change_settle_batch_size
                    )
                    await store.prune_published(
                        older_than_days=settings.retention.outbox_published_retention_days,
                        limit=settings.retention.cleanup_batch_size,
                    )
                    if settings.retention.stream_trim_enabled:
                        trimmed = await stream.trim_consumed_before(
                            settings.retention.stream_max_len
                        )
                        if trimmed:
                            telemetry.queue_trimmed.inc(trimmed)
                            logger.info("queue_stream_trimmed", trimmed_count=trimmed)
                    stats = await store.backlog_stats()
                    telemetry.outbox_pending.set(stats.pending_count)
                    telemetry.outbox_oldest_age.set(stats.oldest_eligible_age_seconds)
                    last_reconcile = now
                telemetry.publisher_ready.set(1)
                count = await publisher.run_once()
                if count:
                    continue
            except _TRANSIENT_ERRORS as exc:
                telemetry.publisher_ready.set(0)
                dependency = (
                    "postgres"
                    if isinstance(exc, (DatabaseError, PoolTimeout, TooManyRequests))
                    else "redis_queue"
                )
                telemetry.dependencies.labels(dependency).inc()
                logger.warning("publisher_loop_error", dependency=dependency)
            try:
                await asyncio.wait_for(stop.wait(), dispatcher_cfg.poll_seconds)
            except TimeoutError:
                pass
        telemetry.publisher_ready.set(0)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
