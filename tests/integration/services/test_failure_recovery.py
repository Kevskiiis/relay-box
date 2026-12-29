"""Failure-injection integration tests for Redis Streams, outages, and rate limits."""

import asyncio
import os
from uuid import uuid4

import httpx
import pytest
from pytest import MonkeyPatch

from relay_box.apps.api import create_app, lifespan
from relay_box.config.settings import Settings
from relay_box.infrastructure.redis import Cluster
from relay_box.infrastructure.stream_queue import DeliveryStream

pytestmark = [
    pytest.mark.services,
    pytest.mark.skipif(
        os.getenv("RELAY_BOX_TEST_SERVICES") != "1", reason="requires isolated services"
    ),
]


def test_stream_cluster_publish_claim_reclaim_and_ack() -> None:
    async def check() -> None:
        cluster = Cluster(Settings().redis)
        queue = DeliveryStream(cluster)
        consumer = f"sprint1-test-{uuid4()}"
        delivery_id = uuid4()
        try:
            await queue.initialize()
            message_id = await queue.publish(delivery_id, 1)
            items = await queue.read(consumer, count=100)
            job = next(item for item in items if item.message_id == message_id)
            assert job.delivery_id == delivery_id and job.generation == 1
            await asyncio.sleep(0.02)
            _, reclaimed = await queue.reclaim(
                consumer + "-replacement", idle_ms=1, count=100
            )
            assert job in reclaimed
            assert await queue.acknowledge(message_id)
            await cluster.client.xdel("relay-box:{deliveries}:jobs", message_id)
        finally:
            await cluster.close()

    asyncio.run(check())


@pytest.mark.skipif(
    os.getenv("RELAY_BOX_TEST_REDIS_DOWN") != "1", reason="requires stopped cluster"
)
def test_redis_outage_preserves_liveness(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.delenv("RELAY_BOX_DATABASE__DSN", raising=False)
    app = create_app()

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            failure = await client.get("/")
            assert failure.status_code == 503
            assert failure.json()["code"] == "SERVICE_UNAVAILABLE"
            assert (await client.get("/healthz")).status_code == 200

    asyncio.run(check())


def test_redis_outage_or_limit_shared_across_api_instances(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("RELAY_BOX_RATE_LIMIT__REQUESTS", "3")
    monkeypatch.setenv("RELAY_BOX_RATE_LIMIT__WINDOW_SECONDS", "3")
    monkeypatch.delenv("RELAY_BOX_DATABASE__DSN", raising=False)

    async def check() -> None:
        first, second = create_app(), create_app()
        address = f"192.0.2.{1 + uuid4().int % 250}", 12000
        async with (
            lifespan(first),
            lifespan(second),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=first, client=address),
                base_url="http://localhost",
            ) as a,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=second, client=address),
                base_url="http://localhost",
            ) as b,
        ):
            responses = await asyncio.gather(
                *(client.get("/") for client in (a, b, a, b, a, b))
            )
            assert (
                sorted(response.status_code for response in responses)
                == [200] * 3 + [429] * 3
            )
            assert all(
                "Retry-After" in response.headers
                for response in responses
                if response.status_code == 429
            )

    asyncio.run(check())
