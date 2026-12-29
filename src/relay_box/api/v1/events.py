"""Event ingestion and metadata read-back v1 HTTP routes."""

from typing import Annotated, cast
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response

from relay_box.api.auth import TenantContext, require_scoped_tenant
from relay_box.api.runtime import request_runtime
from relay_box.api.v1.headers import is_json_content_type, require_idempotency_key
from relay_box.api.v1.schemas import EventAcceptedResponse, EventMetadataResponse
from relay_box.core.validation import (
    is_valid_event_type,
    parse_strict_json,
    reject_duplicate_json_keys,
)
from relay_box.modules.events import (
    BacklogFull,
    EventConflict,
    EventService,
    fingerprint,
)

router = APIRouter(prefix="/v1/events", tags=["events"])

# Re-exported for compatibility with existing tests.
_object = reject_duplicate_json_keys


def _event_service(request: Request) -> EventService:
    injected = getattr(request.app.state, "event_service", None)
    if injected is not None:
        return cast(EventService, injected)
    runtime = request_runtime(request)
    if runtime.database is None:
        raise HTTPException(503)
    return EventService(
        runtime.database, backlog_limit=runtime.settings.delivery.event_backlog_limit
    )


@router.get("/{event_id}", response_model=EventMetadataResponse)
async def get_event(
    event_id: UUID,
    request: Request,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("events:read"))],
) -> EventMetadataResponse:
    metadata = await _event_service(request).find(tenant.tenant_id, str(event_id))
    if metadata is None:
        raise HTTPException(404)
    return EventMetadataResponse(
        event_id=metadata.event_id,
        event_type=metadata.event_type,
        queued_deliveries=metadata.queued_deliveries,
        created_at=metadata.created_at,
    )


@router.post("", status_code=202, response_model=EventAcceptedResponse)
async def accept_event(
    request: Request,
    response: Response,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("events:write"))],
) -> EventAcceptedResponse:
    key = require_idempotency_key(request)
    if not is_json_content_type(request):
        raise HTTPException(415)
    max_body_bytes = request_runtime(request).settings.security.max_request_body_bytes
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > max_body_bytes:
            raise HTTPException(413)
    if not body:
        raise HTTPException(400)
    try:
        data = parse_strict_json(bytes(body))
        if (
            not isinstance(data, dict)
            or set(data) != {"event_type", "payload"}
            or not isinstance(data["event_type"], str)
            or not is_valid_event_type(data["event_type"])
            or not isinstance(data["payload"], dict)
        ):
            raise ValueError("invalid event envelope")
        # Reject unpaired surrogates and non-finite or overflowing numbers.
        fingerprint(data["event_type"], data["payload"])
    except (ValueError, UnicodeError, RecursionError):
        raise HTTPException(422) from None
    try:
        result = await _event_service(request).accept(
            tenant.tenant_id, key, data["event_type"], data["payload"]
        )
    except EventConflict:
        raise HTTPException(409) from None
    except BacklogFull:
        raise HTTPException(429, headers={"Retry-After": "1"}) from None
    response.status_code = 202 if result.created else 200
    response.headers["Location"] = f"/v1/events/{result.event_id}"
    return EventAcceptedResponse(
        event_id=result.event_id, queued_deliveries=result.queued_deliveries
    )
