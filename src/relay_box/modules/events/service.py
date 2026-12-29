"""Atomic event acceptance and durable fan-out orchestration."""

import hashlib
import json
from typing import Any
from uuid import uuid4

from relay_box.infrastructure.database import Database
from relay_box.modules.deliveries import (
    count_active_backlog,
    create_planned_delivery,
)
from relay_box.modules.dispatcher import enqueue_outbox_intent
from relay_box.modules.endpoints import list_matching_active_endpoints
from relay_box.modules.events import repository
from relay_box.modules.events.schemas import (
    AcceptedEvent,
    BacklogFull,
    EventConflict,
    EventMetadata,
)


def fingerprint(event_type: str, payload: dict[str, Any]) -> bytes:
    """Compute canonical v1 request fingerprint for idempotency conflict detection."""
    canonical = json.dumps(
        [1, event_type, payload],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).digest()


class EventService:
    def __init__(self, database: Database, backlog_limit: int = 10000) -> None:
        if backlog_limit < 1:
            raise ValueError("backlog limit must be positive")
        self.database = database
        self.backlog_limit = backlog_limit

    async def find(self, tenant: str, event_id: str) -> EventMetadata | None:
        """Return acceptance metadata only; never expose event payload on read-back."""
        async with self.database.transaction() as connection:
            return await repository.find_event_metadata(connection, tenant, event_id)

    async def accept(
        self, tenant: str, key: str, event_type: str, payload: dict[str, Any]
    ) -> AcceptedEvent:
        """Atomically persist event, planned deliveries, and outbox intents in one transaction."""
        digest = fingerprint(event_type, payload)
        event_id = str(uuid4())
        async with self.database.transaction() as connection:
            await repository.acquire_tenant_ingest_lock(connection, tenant)
            existing = await repository.find_event_by_idempotency_key(
                connection, tenant, key
            )
            if existing is not None:
                if existing[1] != digest:
                    raise EventConflict
                return AcceptedEvent(
                    event_id=existing[0], queued_deliveries=existing[2], created=False
                )
            backlog = await count_active_backlog(connection, tenant)
            endpoints = await list_matching_active_endpoints(
                connection, tenant, event_type
            )
            if backlog + len(endpoints) > self.backlog_limit:
                raise BacklogFull
            await repository.insert_event(
                connection,
                event_id,
                tenant,
                event_type,
                payload,
                key,
                digest,
                len(endpoints),
            )
            for endpoint in endpoints:
                delivery_id = await create_planned_delivery(
                    connection,
                    tenant,
                    event_id,
                    endpoint.id,
                    endpoint.url,
                    endpoint.destination_revision,
                )
                await enqueue_outbox_intent(connection, tenant, delivery_id, 1)
            return AcceptedEvent(
                event_id=event_id,
                queued_deliveries=len(endpoints),
                created=True,
            )
