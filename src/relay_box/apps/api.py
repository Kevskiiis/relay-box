"""FastAPI HTTP process composition root and uvicorn runner."""

import asyncio
import os
import secrets
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager

import structlog
import uvicorn
from fastapi import APIRouter, FastAPI, Request
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg import AsyncConnection
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout, TooManyRequests
from pydantic import BaseModel
from starlette.exceptions import HTTPException
from starlette.responses import Response
from starlette.types import ASGIApp

from relay_box.api.auth import DatabaseTenantResolver, TenantResolver
from relay_box.api.errors import UnhandledErrors, register_error_handlers
from relay_box.api.middleware.policy import RuntimeHTTP
from relay_box.api.runtime import api_runtime, request_runtime
from relay_box.api.v1 import v1_router
from relay_box.config.settings import Settings
from relay_box.config.version import APP_VERSION
from relay_box.core.security import SecretCipher
from relay_box.infrastructure.database import Row
from relay_box.infrastructure.redis import CLUSTER_FAILURES
from relay_box.modules.deliveries import (
    DeliveryService,
    release_waiting_deliveries_for_endpoint,
    settle_destination_changed_for_endpoint,
)
from relay_box.modules.endpoints import EndpointService
from relay_box.modules.events import EventService
from relay_box.observability.logging import configure_logging

_DEPENDENCY_FAILURES = (*CLUSTER_FAILURES, DatabaseError, PoolTimeout, TooManyRequests)


class HealthResponse(BaseModel):
    status: str


class SecureFastAPI(FastAPI):
    def build_middleware_stack(self) -> ASGIApp:
        return RuntimeHTTP(super().build_middleware_stack())


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    settings = Settings()
    configure_logging(settings.observability.log_level)
    async with api_runtime(settings) as runtime:
        application.state.settings = settings
        application.state.runtime = runtime
        if runtime.database is not None:
            if application.state.tenant_resolver is None:
                application.state.tenant_resolver = DatabaseTenantResolver(
                    runtime.database
                )
            if application.state.event_service is None:
                application.state.event_service = EventService(
                    runtime.database,
                    backlog_limit=settings.delivery.event_backlog_limit,
                )
            cursor_key = (
                settings.secrets.decode_cursor_key()
                if settings.secrets.cursor_key is not None
                else None
            )
            if application.state.delivery_service is None and cursor_key is not None:
                application.state.delivery_service = DeliveryService(
                    runtime.database, cursor_key
                )
            if (
                application.state.endpoint_service is None
                and cursor_key is not None
                and settings.secrets.keys_json is not None
                and settings.secrets.active_key_id is not None
            ):
                cipher = SecretCipher(
                    settings.secrets.decode_keys(),
                    settings.secrets.active_key_id,
                )
                batch_size = settings.delivery.url_change_settle_batch_size

                async def on_destination_changed(
                    connection: AsyncConnection[Row],
                    tenant_id: str,
                    endpoint_id: str,
                    revision: int,
                ) -> int:
                    return await settle_destination_changed_for_endpoint(
                        connection, tenant_id, endpoint_id, revision, limit=batch_size
                    )

                async def on_endpoint_resumed(
                    connection: AsyncConnection[Row],
                    tenant_id: str,
                    endpoint_id: str,
                    revision: int,
                ) -> int:
                    return await release_waiting_deliveries_for_endpoint(
                        connection, tenant_id, endpoint_id, revision, limit=batch_size
                    )

                application.state.endpoint_service = EndpointService(
                    runtime.database,
                    cipher,
                    cursor_key,
                    on_destination_changed=on_destination_changed,
                    on_endpoint_resumed=on_endpoint_resumed,
                )
        yield


router = APIRouter(tags=["meta"])


@router.get("/")
async def root() -> dict[str, str]:
    """Return basic service metadata."""
    return {"service": "relay-box", "status": "ok"}


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    """Report whether the API process is accepting requests."""
    return HealthResponse(status="ok")


@router.get("/healthz")
async def liveness() -> dict[str, str]:
    """Return process liveness and the running version."""
    return {"status": "ok", "version": APP_VERSION}


async def _probe(operation: Awaitable[None]) -> bool:
    try:
        async with asyncio.timeout(1):
            await operation
    except _DEPENDENCY_FAILURES:
        return False
    return True


@router.get("/readyz", include_in_schema=False)
async def readiness(request: Request) -> dict[str, str]:
    runtime = request_runtime(request)
    if (
        runtime.stopping
        or runtime.database is None
        or (runtime.enforce_limits and runtime.limiter_redis is None)
    ):
        raise HTTPException(503)
    probes = {"postgres": runtime.database.ping()}
    if runtime.enforce_limits and runtime.limiter_redis is not None:
        probes["redis"] = runtime.limiter_redis.ping()
    results = await asyncio.gather(
        *(_probe(operation) for operation in probes.values())
    )
    for name, success in zip(probes, results, strict=True):
        if not success:
            runtime.telemetry.dependencies.labels(name).inc()
    if not all(results):
        raise HTTPException(503)
    return {"status": "ready", "version": APP_VERSION}


@router.get("/metrics", include_in_schema=False)
async def metrics(request: Request) -> Response:
    runtime = request_runtime(request)
    token = runtime.settings.observability.metrics_token
    if token is None:
        raise HTTPException(404)
    supplied = request.headers.getlist("authorization")
    expected = ("Bearer " + token.get_secret_value()).encode("utf-8")
    if len(supplied) != 1 or not secrets.compare_digest(
        supplied[0].encode("utf-8"), expected
    ):
        structlog.get_logger().warning(
            "metrics_auth_failed",
            method=request.method,
            route="/metrics",
        )
        raise HTTPException(401, headers={"WWW-Authenticate": "Bearer"})
    return Response(
        generate_latest(runtime.telemetry.registry),
        headers={"Content-Type": CONTENT_TYPE_LATEST},
    )


def _default_docs_enabled() -> bool:
    explicit = os.getenv("RELAY_BOX_APP__DOCS_ENABLED")
    if explicit is not None:
        return explicit.lower() in {"1", "true", "yes"}
    return os.getenv("RELAY_BOX_APP__ENV", "development").lower() != "production"


def create_app(
    tenant_resolver: TenantResolver | None = None,
    *,
    docs_enabled: bool | None = None,
) -> FastAPI:
    serve_docs = docs_enabled if docs_enabled is not None else _default_docs_enabled()
    application = SecureFastAPI(
        title="Relay Box",
        version=APP_VERSION,
        lifespan=lifespan,
        docs_url="/docs" if serve_docs else None,
        redoc_url="/redoc" if serve_docs else None,
        openapi_url="/openapi.json" if serve_docs else None,
    )
    application.add_middleware(UnhandledErrors)
    application.state.tenant_resolver = tenant_resolver
    application.state.endpoint_service = None
    application.state.event_service = None
    application.state.delivery_service = None
    register_error_handlers(application)
    application.include_router(router)
    application.include_router(v1_router)
    return application


app = create_app()


def main() -> None:
    uvicorn.run(
        "relay_box.apps.api:app",
        host="0.0.0.0",
        port=8000,
        proxy_headers=False,
        server_header=False,
        access_log=False,
        timeout_keep_alive=5,
        timeout_graceful_shutdown=15,
        limit_concurrency=256,
    )


if __name__ == "__main__":
    main()
