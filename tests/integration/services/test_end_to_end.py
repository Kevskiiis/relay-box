"""End-to-end PostgreSQL -> outbox -> Redis Streams -> worker -> replay tests."""

import asyncio
import os
import secrets
from collections.abc import Sequence
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection

from relay_box.config.settings import Settings
from relay_box.core.security import SecretCipher, api_key_digest
from relay_box.infrastructure.database import Database, Row
from relay_box.infrastructure.redis import Cluster
from relay_box.infrastructure.stream_queue import DeliveryStream
from relay_box.modules.deliveries import (
    DeliveryError,
    DeliveryService,
    get_eligible_outbox_deliveries,
    release_waiting_deliveries_for_endpoint,
    settle_destination_changed_for_endpoint,
)
from relay_box.modules.dispatcher import PostgresOutbox, Publisher
from relay_box.modules.endpoints import EndpointService
from relay_box.modules.events import EventConflict, EventService
from relay_box.modules.tenants import SCOPES, TenantAuthenticator, TenantOperator
from relay_box.worker.processor import DeliveryWorker
from relay_box.worker.store import PostgresDeliveries
from relay_box.worker.transport import DeliveryResponse

pytestmark = [
    pytest.mark.services,
    pytest.mark.skipif(
        os.getenv("RELAY_BOX_TEST_SERVICES") != "1", reason="requires isolated services"
    ),
]


def test_full_delivery_lifecycle_and_replay() -> None:
    async def check() -> None:
        settings = Settings()
        db = Database(settings.database)
        cluster = Cluster(settings.redis)
        cipher = SecretCipher({"v1": secrets.token_bytes(32)}, "v1")
        cursor_key = secrets.token_bytes(32)
        await db.open()
        stream = DeliveryStream(cluster)
        await stream.initialize()
        try:
            operator = TenantOperator(db)
            tenant_id = await operator.create_tenant(
                f"tenant-{uuid4().hex[:8]}", "ci-operator"
            )
            issued = await operator.issue(tenant_id, sorted(SCOPES), "ci-operator")
            principal = await TenantAuthenticator(db).resolve(
                api_key_digest(issued.key)
            )
            assert principal is not None and principal.tenant_id == str(tenant_id)

            async def on_changed(conn: object, tid: str, eid: str, rev: int) -> int:
                return await settle_destination_changed_for_endpoint(
                    conn,  # type: ignore[arg-type]
                    tid,
                    eid,
                    rev,
                )

            async def on_resumed(conn: object, tid: str, eid: str, rev: int) -> int:
                return await release_waiting_deliveries_for_endpoint(
                    conn,  # type: ignore[arg-type]
                    tid,
                    eid,
                    rev,
                )

            endpoints = EndpointService(
                db,
                cipher,
                cursor_key,
                on_destination_changed=on_changed,
                on_endpoint_resumed=on_resumed,
            )
            endpoint, secret = await endpoints.create(
                str(tenant_id),
                str(issued.credential_id),
                "ep-create-1",
                "https://hooks.example.com/relay",
                ["order.created"],
            )
            assert secret is not None
            same_endpoint, retry_secret = await endpoints.create(
                str(tenant_id),
                str(issued.credential_id),
                "ep-create-1",
                "https://hooks.example.com/relay",
                ["order.created"],
            )
            assert same_endpoint.id == endpoint.id and retry_secret is None

            events = EventService(db)
            accepted = await events.accept(
                str(tenant_id), "evt-1", "order.created", {"order_id": 42}
            )
            assert accepted.created and accepted.queued_deliveries == 1
            meta = await events.find(str(tenant_id), accepted.event_id)
            assert meta is not None and meta.event_type == "order.created"
            duplicate = await events.accept(
                str(tenant_id), "evt-1", "order.created", {"order_id": 42}
            )
            assert not duplicate.created and duplicate.event_id == accepted.event_id
            with pytest.raises(EventConflict):
                await events.accept(
                    str(tenant_id), "evt-1", "order.created", {"order_id": 99}
                )

            # Publish from PostgreSQL outbox -> Redis Cluster stream
            async def check_eligibility(
                conn: AsyncConnection[Row],
                candidates: Sequence[tuple[UUID, int]],
                require_due: bool,
            ) -> set[tuple[UUID, int]]:
                return await get_eligible_outbox_deliveries(
                    conn, candidates, require_due=require_due
                )

            outbox = PostgresOutbox(db, eligibility_checker=check_eligibility)
            publisher = Publisher(outbox, stream)
            assert await publisher.run_once() >= 1

            # Consume exact job and force permanent 410 so we can test replay
            jobs = await stream.read(f"ci-{uuid4()}", count=100)
            deliveries = DeliveryService(db, cursor_key)
            page = await deliveries.list_deliveries(
                str(tenant_id), None, accepted.event_id, None, 10, None
            )
            assert len(page.items) == 1
            delivery_id = page.items[0].id
            matching = next(j for j in jobs if str(j.delivery_id) == delivery_id)

            transport = AsyncMock()
            transport.send.return_value = DeliveryResponse(410, b"gone")
            worker = DeliveryWorker(PostgresDeliveries(db, cipher), stream, transport)
            await worker.process(matching)

            dead = await deliveries.get(str(tenant_id), delivery_id)
            assert dead.state == "dead_letter" and dead.attempt_count == 1

            # Replay dead letter -> generation 2, lifetime attempts preserved
            replayed = await deliveries.replay(
                str(tenant_id), str(issued.credential_id), delivery_id, "rep-1"
            )
            assert replayed.created and replayed.generation == 2
            replay_dup = await deliveries.replay(
                str(tenant_id), str(issued.credential_id), delivery_id, "rep-1"
            )
            assert not replay_dup.created and replay_dup.generation == 2

            # URL change settles unsent work as non-replayable destination_changed
            await endpoints.mutate(
                str(tenant_id),
                str(issued.credential_id),
                endpoint.id,
                endpoint.etag,
                {"url": "https://hooks.example.com/new-relay"},
            )
            settled = await deliveries.get(str(tenant_id), delivery_id)
            assert (
                settled.state == "dead_letter"
                and settled.last_outcome == "destination_changed"
            )
            with pytest.raises(DeliveryError) as exc:
                await deliveries.replay(
                    str(tenant_id), str(issued.credential_id), delivery_id, "rep-2"
                )
            assert exc.value.status == 409

            # Confirm foreign tenant cannot read delivery
            other_tenant = await operator.create_tenant(
                f"other-{uuid4().hex[:8]}", "ci-operator"
            )
            with pytest.raises(DeliveryError) as not_found:
                await deliveries.get(str(other_tenant), str(UUID(delivery_id)))
            assert not_found.value.status == 404
        finally:
            await cluster.close()
            await db.close()

    asyncio.run(check())
