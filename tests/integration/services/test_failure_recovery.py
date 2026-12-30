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


def test_stale_lease_token_cannot_complete_and_reconcile_rebuilds_lost_job() -> None:
    async def check() -> None:
        import secrets
        from collections.abc import Sequence
        from uuid import UUID

        from psycopg import AsyncConnection

        from relay_box.core.security import SecretCipher
        from relay_box.infrastructure.database import Database, Row
        from relay_box.modules.deliveries import (
            complete_delivery_attempt,
            get_eligible_outbox_deliveries,
        )
        from relay_box.modules.dispatcher import PostgresOutbox
        from relay_box.modules.endpoints import EndpointService
        from relay_box.modules.events import EventService
        from relay_box.modules.tenants import SCOPES, TenantOperator

        settings = Settings()
        db = Database(settings.database)
        cipher = SecretCipher({"v1": secrets.token_bytes(32)}, "v1")
        cursor_key = secrets.token_bytes(32)
        await db.open()
        try:
            operator = TenantOperator(db)
            tenant_id = await operator.create_tenant(
                f"recover-{uuid4().hex[:8]}", "ci-operator"
            )
            cred = await operator.issue(tenant_id, sorted(SCOPES), "ci-operator")
            endpoints = EndpointService(db, cipher, cursor_key)
            await endpoints.create(
                str(tenant_id),
                str(cred.credential_id),
                "ep-rec-1",
                "https://hooks.example.com/recover",
                ["order.created"],
            )
            events = EventService(db)
            accepted = await events.accept(
                str(tenant_id), "evt-rec-1", "order.created", {"ok": True}
            )
            assert accepted.queued_deliveries == 1

            async with db.transaction() as conn:
                cur = await conn.execute(
                    "SELECT id FROM deliveries WHERE tenant_id = %s AND event_id = %s",
                    (tenant_id, accepted.event_id),
                )
                row = await cur.fetchone()
                assert row is not None
                delivery_id: UUID = row[0]
                stale = await complete_delivery_attempt(
                    conn,
                    delivery_id,
                    1,
                    uuid4(),
                    outcome_kind="success",
                    http_status=200,
                    latency_ms=5,
                    response_snippet=b"",
                    max_attempts=5,
                )
                assert stale.committed is False

                # Simulate acknowledged publish followed by a wiped Redis stream.
                await conn.execute(
                    """
                    UPDATE delivery_outbox
                    SET published_at = now() - interval '10 minutes',
                        last_reconciled_at = NULL
                    WHERE tenant_id = %s AND delivery_id = %s
                    """,
                    (tenant_id, delivery_id),
                )

            async def checker(
                conn: AsyncConnection[Row],
                candidates: Sequence[tuple[UUID, int]],
                require_due: bool,
            ) -> set[tuple[UUID, int]]:
                return await get_eligible_outbox_deliveries(
                    conn, candidates, require_due=require_due
                )

            outbox = PostgresOutbox(db, eligibility_checker=checker)
            recovered = await outbox.reconcile(limit=100)
            assert recovered >= 1
        finally:
            await db.close()

    asyncio.run(check())
