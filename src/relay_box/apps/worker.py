"""Redis Streams delivery worker process entrypoint."""

import asyncio
import base64
import json
import os
import signal
from contextlib import AsyncExitStack
from uuid import uuid4

import structlog
from prometheus_client import start_http_server
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout, TooManyRequests

from relay_box.config.settings import Settings, WorkerRuntimeSettings
from relay_box.core.security import SecretCipher
from relay_box.infrastructure.database import Database
from relay_box.infrastructure.redis import CLUSTER_FAILURES, Cluster
from relay_box.infrastructure.stream_queue import DeliveryStream
from relay_box.modules.deliveries import oldest_eligible_delivery_age_seconds
from relay_box.observability.logging import configure_logging
from relay_box.observability.telemetry import Telemetry
from relay_box.worker.consumer import consume
from relay_box.worker.processor import DeliveryWorker
from relay_box.worker.store import PostgresDeliveries
from relay_box.worker.transport import OutboundHTTPS

_TRANSIENT_ERRORS = (*CLUSTER_FAILURES, DatabaseError, PoolTimeout, TooManyRequests)


def cipher_from_settings(settings: Settings) -> SecretCipher:
    """Build SecretCipher from typed settings, falling back to legacy env vars."""
    if (
        settings.secrets.keys_json is not None
        and settings.secrets.active_key_id is not None
    ):
        return SecretCipher(
            settings.secrets.decode_keys(),
            settings.secrets.active_key_id,
        )
    keys = json.loads(os.environ["RELAY_BOX_SECRET_KEYS"])
    if not isinstance(keys, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in keys.items()
    ):
        raise ValueError("invalid secret key configuration")
    return SecretCipher(
        {k: base64.b64decode(v, validate=True) for k, v in keys.items()},
        os.environ["RELAY_BOX_SECRET_ACTIVE_KEY_ID"],
    )


async def run() -> None:
    settings = WorkerRuntimeSettings()
    configure_logging(settings.observability.log_level)
    logger = structlog.get_logger()
    cipher = cipher_from_settings(settings)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    async with AsyncExitStack() as stack:
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
            stack.callback(loop.remove_signal_handler, sig)
        endpoint = settings.observability.otlp_endpoint
        telemetry = Telemetry("delivery-worker", str(endpoint) if endpoint else None)
        stack.push_async_callback(telemetry.aclose)

        database = Database(settings.database, telemetry)
        stack.push_async_callback(database.close)
        await database.open(wait=False)

        cluster = Cluster(settings.redis)
        stack.push_async_callback(cluster.close)
        stream = DeliveryStream(cluster)

        if settings.worker.metrics_loopback_port:
            server, thread = start_http_server(
                settings.worker.metrics_loopback_port,
                addr="127.0.0.1",
                registry=telemetry.registry,
            )
            stack.push_async_callback(asyncio.to_thread, thread.join, 2)
            stack.callback(server.server_close)
            stack.push_async_callback(asyncio.to_thread, server.shutdown)

        policy = settings.delivery
        worker_cfg = settings.worker
        store = PostgresDeliveries(
            database,
            cipher,
            lease_seconds=worker_cfg.lease_seconds,
            max_attempts=policy.max_attempts,
            retry_base_seconds=policy.retry_base_seconds,
            retry_max_seconds=policy.retry_max_seconds,
            circuit_failure_threshold=policy.circuit_failure_threshold,
            circuit_cooldown_seconds=policy.circuit_cooldown_seconds,
            per_tenant_concurrency=worker_cfg.per_tenant_concurrency,
            per_destination_concurrency=worker_cfg.per_destination_concurrency,
        )
        worker = DeliveryWorker(
            store,
            stream,
            OutboundHTTPS(),
            telemetry=telemetry,
            lease_renew_seconds=worker_cfg.lease_renew_seconds,
            max_lease_seconds=worker_cfg.max_lease_seconds,
        )
        consumer_id = f"delivery-worker-{uuid4()}"
        while not stop.is_set():
            try:
                telemetry.oldest_work_age.set(
                    await oldest_eligible_delivery_age_seconds(database)
                )
                telemetry.worker_ready.set(1)
                await consume(
                    stream,
                    worker,
                    stop,
                    consumer_id,
                    idle_ms=worker_cfg.lease_seconds * 1000,
                    poll_seconds=worker_cfg.poll_seconds,
                    batch_size=worker_cfg.batch_size,
                    concurrency=worker_cfg.concurrency,
                    shutdown_seconds=worker_cfg.shutdown_seconds,
                    telemetry=telemetry,
                )
            except _TRANSIENT_ERRORS as exc:
                telemetry.worker_ready.set(0)
                dependency = (
                    "postgres"
                    if isinstance(exc, (DatabaseError, PoolTimeout, TooManyRequests))
                    else "redis_queue"
                )
                telemetry.dependencies.labels(dependency).inc()
                logger.warning("delivery_worker_loop_error", dependency=dependency)
                try:
                    await asyncio.wait_for(stop.wait(), worker_cfg.poll_seconds)
                except TimeoutError:
                    pass
        telemetry.worker_ready.set(0)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
