"""Tenant-scoped endpoint management, secret rotation, and circuit state logic."""

import hashlib
import json
import secrets
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from psycopg import AsyncConnection

from relay_box.core.security import SecretCipher, decode_cursor, encode_cursor
from relay_box.core.url_policy import validate_destination_url
from relay_box.core.validation import validate_subscriptions
from relay_box.infrastructure.database import Database, Row
from relay_box.modules.endpoints import repository
from relay_box.modules.endpoints.schemas import (
    CircuitUpdateResult,
    DestinationChangedHook,
    EndpointDeliveryCredentials,
    EndpointError,
    EndpointMutationResult,
    EndpointPage,
    EndpointResumedHook,
    EndpointStatus,
    EndpointView,
)


def etag(item: EndpointView) -> str:
    """Return an opaque strong validator tied to the mutable endpoint version."""
    return item.etag


async def get_endpoint_for_delivery_claim(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    cipher: SecretCipher,
    *,
    circuit_cooldown_seconds: int = 300,
) -> EndpointDeliveryCredentials | None:
    """Lock an endpoint for dispatch and decrypt active (and unexpired previous) secrets."""
    locked = await repository.lock_endpoint_secret_row(
        connection, tenant_id, endpoint_id, circuit_cooldown_seconds
    )
    if locked is None:
        return None
    ep_id, status, circuit_open, revision, active_sealed, prev_sealed, grace_until = (
        locked
    )
    context = f"{tenant_id}:{ep_id}".encode()
    secret = cipher.decrypt(active_sealed, context)
    previous_secret = (
        cipher.decrypt(prev_sealed, context) if prev_sealed is not None else None
    )
    return EndpointDeliveryCredentials(
        id=ep_id,
        status=status,
        circuit_open=circuit_open,
        destination_revision=revision,
        secret=secret,
        previous_secret=previous_secret,
        grace_until=grace_until,
    )


async def record_endpoint_delivery_outcome(
    connection: AsyncConnection[Row],
    tenant_id: str,
    endpoint_id: str,
    *,
    succeeded: bool,
    counts_toward_circuit: bool,
    failure_threshold: int,
) -> CircuitUpdateResult:
    """Update circuit state without overriding operator pause; bump version on transition."""
    if failure_threshold < 1:
        raise ValueError("failure_threshold must be positive")
    if succeeded:
        await repository.reset_circuit_on_success(connection, tenant_id, endpoint_id)
        return CircuitUpdateResult(circuit_open=False, newly_opened=False)
    if not counts_toward_circuit:
        return CircuitUpdateResult(circuit_open=False, newly_opened=False)
    current = await repository.lock_circuit_state(connection, tenant_id, endpoint_id)
    if current is None:
        return CircuitUpdateResult(circuit_open=False, newly_opened=False)
    was_open, failures = current
    next_failures = failures + 1
    should_open = was_open or next_failures >= failure_threshold
    newly_opened = should_open and not was_open
    await repository.update_circuit_on_failure(
        connection,
        tenant_id,
        endpoint_id,
        next_failures,
        should_open,
        newly_opened,
        was_open,
    )
    return CircuitUpdateResult(circuit_open=should_open, newly_opened=newly_opened)


async def revoke_previous_secret(
    database: Database,
    tenant_id: str,
    endpoint_id: str,
    operator_id: str,
) -> bool:
    """Emergency operator action: immediately clear previous signing secret and audit."""
    if not operator_id.strip() or len(operator_id) > 200:
        raise ValueError("operator identity must be 1-200 characters")
    async with database.transaction() as connection:
        cleared = await repository.clear_previous_secret_for_endpoint(
            connection, tenant_id, endpoint_id
        )
        if not cleared:
            return False
        await repository.insert_endpoint_audit(
            connection, tenant_id, endpoint_id, operator_id, "revoke_previous_secret"
        )
        return True


async def purge_expired_previous_secrets(
    database: Database, *, limit: int = 100
) -> int:
    """Clear expired previous encrypted signing secrets in bounded batches."""
    if not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    async with database.transaction() as connection:
        return await repository.clear_expired_previous_secrets(connection, limit)


class EndpointService:
    def __init__(
        self,
        database: Database,
        cipher: SecretCipher,
        cursor_key: bytes,
        *,
        on_destination_changed: DestinationChangedHook | None = None,
        on_endpoint_resumed: EndpointResumedHook | None = None,
    ) -> None:
        if len(cursor_key) < 32:
            raise ValueError("cursor key must be at least 32 bytes")
        self.db = database
        self.cipher = cipher
        self.cursor_key = cursor_key
        self._on_destination_changed = on_destination_changed
        self._on_endpoint_resumed = on_endpoint_resumed

    def _encode_cursor(
        self, tenant: str, status: str | None, position: list[str]
    ) -> str:
        binding = ["v1/endpoints", tenant, status, "created_at,id"]
        return encode_cursor(self.cursor_key, binding, position)

    def _decode_cursor(self, token: str, tenant: str, status: str | None) -> list[str]:
        binding = ["v1/endpoints", tenant, status, "created_at,id"]
        try:
            position = decode_cursor(self.cursor_key, token, binding)
            if (
                len(position) != 2
                or not isinstance(position[0], str)
                or not isinstance(position[1], str)
            ):
                raise ValueError("invalid cursor position")
            datetime.fromisoformat(position[0])
            UUID(position[1])
            return position
        except (ValueError, TypeError):
            raise EndpointError(400) from None

    async def create(
        self, tenant: str, actor: str, key: str, url: str, events: list[str]
    ) -> tuple[EndpointView, str | None]:
        url = validate_destination_url(url)
        events = validate_subscriptions(events)
        fingerprint = hashlib.sha256(
            json.dumps([url, events], separators=(",", ":")).encode("utf-8")
        ).digest()
        async with self.db.transaction() as connection:
            await repository.acquire_create_lock(connection, tenant, key)
            existing = await repository.find_create_key(connection, tenant, key)
            if existing is not None:
                if existing[0] != fingerprint:
                    raise EndpointError(409)
                found = await repository.find_endpoint(connection, tenant, existing[1])
                if found is None:
                    raise EndpointError(404)
                return found, None
            endpoint_id = str(uuid4())
            secret = secrets.token_urlsafe(32)
            sealed = self.cipher.encrypt(
                secret.encode("utf-8"), f"{tenant}:{endpoint_id}".encode()
            )
            item = await repository.insert_endpoint(
                connection, endpoint_id, tenant, url, events, sealed
            )
            await repository.insert_create_key(
                connection, tenant, key, fingerprint, endpoint_id
            )
            await repository.insert_endpoint_audit(
                connection, tenant, endpoint_id, actor, "create"
            )
            return item, secret

    async def get(self, tenant: str, endpoint_id: str) -> EndpointView:
        async with self.db.transaction() as connection:
            item = await repository.find_endpoint(connection, tenant, endpoint_id)
        if item is None:
            raise EndpointError(404)
        return item

    async def list(
        self, tenant: str, status: str | None, limit: int, cursor: str | None
    ) -> EndpointPage:
        position = self._decode_cursor(cursor, tenant, status) if cursor else None
        async with self.db.transaction() as connection:
            rows = await repository.list_endpoints_page(
                connection, tenant, status, position, limit
            )
        items = rows[:limit]
        next_cursor = (
            self._encode_cursor(
                tenant, status, [items[-1].created_at.isoformat(), items[-1].id]
            )
            if len(rows) > limit
            else None
        )
        return EndpointPage(items=items, next_cursor=next_cursor)

    async def mutate(
        self,
        tenant: str,
        actor: str,
        endpoint_id: str,
        match: str,
        changes: dict[str, Any] | None,
    ) -> EndpointMutationResult:
        if match == "*" or match.startswith("W/"):
            raise EndpointError(412)
        async with self.db.transaction() as connection:
            locked = await repository.lock_endpoint_with_rotation_state(
                connection, tenant, endpoint_id
            )
            if locked is None:
                raise EndpointError(404)
            current, has_active_previous_secret = locked
            if match != etag(current):
                raise EndpointError(412)
            secret: str | None = None
            destination_changed = False
            resumed = False
            if changes is None:
                if has_active_previous_secret:
                    raise EndpointError(409)
                secret = secrets.token_urlsafe(32)
                sealed = self.cipher.encrypt(
                    secret.encode("utf-8"), f"{tenant}:{endpoint_id}".encode()
                )
                await repository.rotate_endpoint_secret(
                    connection, tenant, endpoint_id, sealed
                )
                action = "rotate"
            else:
                url = (
                    validate_destination_url(changes["url"])
                    if "url" in changes
                    else current.url
                )
                events = (
                    validate_subscriptions(changes["events"])
                    if "events" in changes
                    else current.events
                )
                requested_status: EndpointStatus | None = changes.get("status")
                status: EndpointStatus = requested_status or current.status
                destination_changed = url != current.url
                resumed = requested_status == "active" and (
                    current.status == "paused" or current.circuit_open
                )
                await repository.update_endpoint_config(
                    connection,
                    tenant,
                    endpoint_id,
                    url,
                    events,
                    status,
                    requested_status,
                    destination_changed,
                )
                action = "update"
            await repository.insert_endpoint_audit(
                connection, tenant, endpoint_id, actor, action
            )
            updated = await repository.find_endpoint(connection, tenant, endpoint_id)
            if updated is None:
                raise RuntimeError("endpoint row missing after update")
            if destination_changed and self._on_destination_changed is not None:
                await self._on_destination_changed(
                    connection, tenant, endpoint_id, updated.destination_revision
                )
            elif resumed and self._on_endpoint_resumed is not None:
                await self._on_endpoint_resumed(
                    connection, tenant, endpoint_id, updated.destination_revision
                )
            return EndpointMutationResult(
                endpoint=updated,
                signing_secret=secret,
                destination_changed=destination_changed,
                resumed=resumed,
            )
