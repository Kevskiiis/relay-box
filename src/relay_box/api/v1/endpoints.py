"""Endpoint management v1 HTTP routes."""

from typing import Annotated, Literal, cast
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from relay_box.api.auth import TenantContext, require_scoped_tenant
from relay_box.api.middleware.rate_limiter import rate_limit
from relay_box.api.runtime import request_runtime
from relay_box.api.v1.headers import (
    is_json_content_type,
    require_idempotency_key,
    require_if_match,
)
from relay_box.api.v1.schemas import (
    EndpointCreateRequest,
    EndpointListResponse,
    EndpointPatchRequest,
    EndpointResponse,
    EndpointSecretResponse,
)
from relay_box.core.validation import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE
from relay_box.modules.endpoints import (
    EndpointError,
    EndpointService,
    EndpointView,
    etag,
)

router = APIRouter(prefix="/v1/endpoints", tags=["endpoints"])


def _endpoint_service(request: Request) -> EndpointService:
    result = getattr(request.app.state, "endpoint_service", None)
    if result is None:
        raise HTTPException(503)
    return cast(EndpointService, result)


def _to_response(item: EndpointView) -> EndpointResponse:
    return EndpointResponse(
        id=item.id,
        url=item.url,
        events=item.events,
        status=item.status,
        circuit_open=item.circuit_open,
        destination_revision=item.destination_revision,
        version=item.version,
        created_at=item.created_at,
        updated_at=item.updated_at,
    )


def _to_secret_response(item: EndpointView, secret: str) -> EndpointSecretResponse:
    return EndpointSecretResponse(
        id=item.id,
        url=item.url,
        events=item.events,
        status=item.status,
        circuit_open=item.circuit_open,
        destination_revision=item.destination_revision,
        version=item.version,
        created_at=item.created_at,
        updated_at=item.updated_at,
        signing_secret=secret,
    )


@router.post(
    "", status_code=201, response_model=EndpointSecretResponse | EndpointResponse
)
async def create_endpoint(
    body: EndpointCreateRequest,
    request: Request,
    response: Response,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("endpoints:write"))],
) -> EndpointSecretResponse | EndpointResponse:
    if not is_json_content_type(request):
        raise HTTPException(415)
    key = require_idempotency_key(request)
    try:
        item, secret = await _endpoint_service(request).create(
            tenant.tenant_id, tenant.credential_id, key, body.url, body.events
        )
    except EndpointError as exc:
        raise HTTPException(exc.status) from None
    response.status_code = 201 if secret is not None else 200
    response.headers["Location"] = f"/v1/endpoints/{item.id}"
    response.headers["ETag"] = etag(item)
    if secret is not None:
        return _to_secret_response(item, secret)
    return _to_response(item)


@router.get("", response_model=EndpointListResponse)
async def list_endpoints(
    request: Request,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("endpoints:read"))],
    status: Literal["active", "paused"] | None = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
) -> EndpointListResponse:
    try:
        page = await _endpoint_service(request).list(
            tenant.tenant_id, status, limit, cursor
        )
    except EndpointError as exc:
        raise HTTPException(exc.status) from None
    return EndpointListResponse(
        items=[_to_response(item) for item in page.items],
        next_cursor=page.next_cursor,
    )


@router.get("/{endpoint_id}", response_model=EndpointResponse)
async def get_endpoint(
    endpoint_id: UUID,
    request: Request,
    response: Response,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("endpoints:read"))],
) -> EndpointResponse:
    try:
        item = await _endpoint_service(request).get(tenant.tenant_id, str(endpoint_id))
    except EndpointError as exc:
        raise HTTPException(exc.status) from None
    response.headers["ETag"] = etag(item)
    return _to_response(item)


@router.patch("/{endpoint_id}", response_model=EndpointResponse)
async def patch_endpoint(
    endpoint_id: UUID,
    body: EndpointPatchRequest,
    request: Request,
    response: Response,
    tenant: Annotated[TenantContext, Depends(require_scoped_tenant("endpoints:write"))],
) -> EndpointResponse:
    if not is_json_content_type(request):
        raise HTTPException(415)
    match = require_if_match(request)
    try:
        result = await _endpoint_service(request).mutate(
            tenant.tenant_id,
            tenant.credential_id,
            str(endpoint_id),
            match,
            body.model_dump(exclude_unset=True),
        )
    except EndpointError as exc:
        raise HTTPException(exc.status) from None
    response.headers["ETag"] = etag(result.endpoint)
    return _to_response(result.endpoint)


@router.post("/{endpoint_id}/rotate-secret", response_model=EndpointSecretResponse)
async def rotate_secret(
    endpoint_id: UUID,
    request: Request,
    response: Response,
    tenant: Annotated[
        TenantContext, Depends(require_scoped_tenant("endpoints:rotate-secret"))
    ],
) -> EndpointSecretResponse:
    limit_status, limit_headers = await rate_limit(
        request_runtime(request), "rotate", tenant.tenant_id
    )
    if limit_status:
        raise HTTPException(limit_status, headers=limit_headers)
    match = require_if_match(request)
    if await request.body():
        raise HTTPException(400)
    try:
        result = await _endpoint_service(request).mutate(
            tenant.tenant_id, tenant.credential_id, str(endpoint_id), match, None
        )
    except EndpointError as exc:
        raise HTTPException(exc.status) from None
    if result.signing_secret is None:
        raise HTTPException(500)
    response.headers["ETag"] = etag(result.endpoint)
    return _to_secret_response(result.endpoint, result.signing_secret)
