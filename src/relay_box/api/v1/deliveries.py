"""Tenant delivery inspection and replay v1 HTTP routes."""

from typing import Annotated, Literal, cast
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from relay_box.api.auth import TenantContext, require_scoped_tenant
from relay_box.api.middleware.rate_limiter import rate_limit
from relay_box.api.runtime import request_runtime
from relay_box.api.v1.headers import require_idempotency_key
from relay_box.api.v1.schemas import (
    DeliveryAttemptListResponse,
    DeliveryAttemptResponse,
    DeliveryListResponse,
    DeliveryResponse,
    ReplayAcceptedResponse,
)
from relay_box.core.validation import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE
from relay_box.modules.deliveries import (
    DeliveryError,
    DeliveryService,
    DeliveryView,
)

router = APIRouter(prefix="/v1/deliveries", tags=["deliveries"])


def _delivery_service(request: Request) -> DeliveryService:
    result = getattr(request.app.state, "delivery_service", None)
    if result is None:
        raise HTTPException(503)
    return cast(DeliveryService, result)


def _to_response(item: DeliveryView) -> DeliveryResponse:
    return DeliveryResponse(
        id=item.id,
        event_id=item.event_id,
        endpoint_id=item.endpoint_id,
        state=item.state,
        generation=item.generation,
        attempt_count=item.attempt_count,
        generation_attempt_count=item.generation_attempt_count,
        next_attempt_at=item.next_attempt_at,
        last_outcome=item.last_outcome,
        created_at=item.created_at,
        updated_at=item.updated_at,
        completed_at=item.completed_at,
        blocker=item.blocker,
    )


@router.get("", response_model=DeliveryListResponse)
async def list_deliveries(
    request: Request,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("deliveries:read"))],
    state: Literal["pending", "retrying", "delivered", "dead_letter"] | None = None,
    event_id: UUID | None = None,
    endpoint_id: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
) -> DeliveryListResponse:
    try:
        page = await _delivery_service(request).list_deliveries(
            tenant.tenant_id,
            state,
            str(event_id) if event_id else None,
            str(endpoint_id) if endpoint_id else None,
            limit,
            cursor,
        )
    except DeliveryError as exc:
        raise HTTPException(exc.status) from None
    return DeliveryListResponse(
        items=[_to_response(item) for item in page.items],
        next_cursor=page.next_cursor,
    )


@router.get("/{delivery_id}", response_model=DeliveryResponse)
async def get_delivery(
    delivery_id: UUID,
    request: Request,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("deliveries:read"))],
) -> DeliveryResponse:
    try:
        item = await _delivery_service(request).get(tenant.tenant_id, str(delivery_id))
    except DeliveryError as exc:
        raise HTTPException(exc.status) from None
    return _to_response(item)


@router.get("/{delivery_id}/attempts", response_model=DeliveryAttemptListResponse)
async def list_attempts(
    delivery_id: UUID,
    request: Request,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("deliveries:read"))],
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
) -> DeliveryAttemptListResponse:
    try:
        page = await _delivery_service(request).attempts(
            tenant.tenant_id, str(delivery_id), limit, cursor
        )
    except DeliveryError as exc:
        raise HTTPException(exc.status) from None
    return DeliveryAttemptListResponse(
        items=[
            DeliveryAttemptResponse(
                attempt_number=attempt.attempt_number,
                generation=attempt.generation,
                outcome=attempt.outcome,
                http_status=attempt.http_status,
                latency_ms=attempt.latency_ms,
                created_at=attempt.created_at,
            )
            for attempt in page.items
        ],
        next_cursor=page.next_cursor,
    )


@router.post(
    "/{delivery_id}/replay", status_code=202, response_model=ReplayAcceptedResponse
)
async def replay_delivery(
    delivery_id: UUID,
    request: Request,
    response: Response,
    tenant: Annotated[
        TenantContext, Depends(require_scoped_tenant("deliveries:replay"))
    ],
) -> ReplayAcceptedResponse:
    limit_status, limit_headers = await rate_limit(
        request_runtime(request), "replay", tenant.tenant_id
    )
    if limit_status:
        raise HTTPException(limit_status, headers=limit_headers)
    key = require_idempotency_key(request)
    if await request.body():
        raise HTTPException(400)
    try:
        result = await _delivery_service(request).replay(
            tenant.tenant_id, tenant.credential_id, str(delivery_id), key
        )
    except DeliveryError as exc:
        raise HTTPException(exc.status) from None
    response.status_code = 202 if result.created else 200
    response.headers["Location"] = f"/v1/deliveries/{result.delivery_id}"
    return ReplayAcceptedResponse(
        delivery_id=result.delivery_id, generation=result.generation
    )
