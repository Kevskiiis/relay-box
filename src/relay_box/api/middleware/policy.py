"""HTTP policies composed around FastAPI; dependencies initialized in lifespan."""

import asyncio
import ipaddress
from time import monotonic
from typing import TYPE_CHECKING, cast
from urllib.parse import parse_qsl, urlsplit

import structlog
from starlette.datastructures import Headers, MutableHeaders
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from relay_box.api.errors import UnhandledErrors, error_response
from relay_box.api.middleware.correlation import CorrelationID
from relay_box.api.middleware.rate_limiter import rate_limit
from relay_box.api.middleware.security_headers import SecurityHeadersMiddleware
from relay_box.api.runtime import Runtime, request_runtime
from relay_box.core.error_codes import ErrorCode
from relay_box.core.validation import parse_strict_json

if TYPE_CHECKING:
    from uvicorn._types import ASGI3Application

_PROBES = {"/health", "/healthz", "/readyz"}
_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
_CORS_ALLOWED_METHODS = ["GET", "HEAD", "OPTIONS", "PATCH", "POST"]
_BODYLESS_V1_SUFFIXES = ("/rotate-secret", "/replay")
_JSON_MUTATION_METHODS = {"POST", "PATCH"}
_FORBIDDEN_QUERY_PARAMS = frozenset(
    {
        "api_key",
        "apikey",
        "access_token",
        "token",
        "secret",
        "signing_secret",
        "authorization",
        "password",
    }
)
_QUOTA_HEADERS = {"x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset"}


def _allowed_host(headers: Headers, allowlist: tuple[str, ...]) -> bool:
    hosts = headers.getlist("host")
    if len(hosts) != 1:
        return False
    raw = hosts[0]
    if not raw or any(ord(character) < 33 for character in raw):
        return False
    try:
        address = urlsplit(f"//{raw}")
        if address.netloc != raw or address.username is not None:
            return False
        if address.port is not None and address.port == 0:
            return False
        host = address.hostname
    except ValueError:
        return False
    return host is not None and any(
        host == item.lower().strip("[]") for item in allowlist
    )


def _has_forbidden_query_param(raw_query: bytes) -> bool:
    if not raw_query:
        return False
    decoded = raw_query.decode("latin-1")
    return any(
        name.lower() in _FORBIDDEN_QUERY_PARAMS
        for name, _value in parse_qsl(decoded, keep_blank_values=True)
    )


def _is_bodyless_v1_route(path: str) -> bool:
    return path.startswith("/v1/") and path.endswith(_BODYLESS_V1_SUFFIXES)


def _has_valid_json_headers(headers: Headers) -> bool:
    content_types = headers.getlist("content-type")
    encodings = headers.getlist("content-encoding")
    return (
        len(content_types) == 1
        and content_types[0].split(";", 1)[0].strip().lower() == "application/json"
        and len(encodings) <= 1
        and (not encodings or encodings[0].lower() == "identity")
    )


class _RequestRejected(Exception):
    def __init__(self, status: int, code: ErrorCode, message: str) -> None:
        self.status = status
        self.code = code
        self.message = message


async def _read_body(
    headers: Headers, receive: Receive, limit: int, timeout: float
) -> bytes | None:
    lengths = headers.getlist("content-length")
    if len(lengths) > 1 or (
        lengths
        and (
            not lengths[0].isascii() or not lengths[0].isdigit() or len(lengths[0]) > 20
        )
    ):
        raise _RequestRejected(400, ErrorCode.BAD_REQUEST, "Invalid Content-Length.")
    if lengths and int(lengths[0]) > limit:
        raise _RequestRejected(
            413, ErrorCode.PAYLOAD_TOO_LARGE, "Request body too large."
        )
    body = bytearray()
    try:
        async with asyncio.timeout(timeout):
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return None
                chunk = message.get("body", b"")
                if len(body) + len(chunk) > limit:
                    raise _RequestRejected(
                        413, ErrorCode.PAYLOAD_TOO_LARGE, "Request body too large."
                    )
                body.extend(chunk)
                if not message.get("more_body", False):
                    if lengths and len(body) != int(lengths[0]):
                        raise _RequestRejected(
                            400, ErrorCode.BAD_REQUEST, "Invalid Content-Length."
                        )
                    return bytes(body)
    except TimeoutError:
        raise _RequestRejected(
            408, ErrorCode.REQUEST_TIMEOUT, "Request body timed out."
        ) from None


async def _validate_v1_payload(
    request: Request,
    data: bytes,
    scope: Scope,
    receive: Receive,
    send: Send,
) -> bool:
    """Validate query hygiene, bodyless routes, media types, and strict JSON.

    Returns True when the request may proceed, False when an error was sent.
    """
    path = request.url.path
    if not path.startswith("/v1/"):
        return True
    if _has_forbidden_query_param(scope.get("query_string", b"")):
        structlog.get_logger().warning("query_secret_rejected", method=request.method)
        await error_response(
            request,
            400,
            ErrorCode.BAD_REQUEST,
            "Credentials are not allowed in query parameters.",
        )(scope, receive, send)
        return False
    if _is_bodyless_v1_route(path):
        if data:
            await error_response(
                request,
                400,
                ErrorCode.BAD_REQUEST,
                "Unexpected request body.",
            )(scope, receive, send)
            return False
        return True
    # Reject explicit non-JSON Content-Type even on empty bodies while leaving
    # headerless unauthorized requests to fail with 401/403 in route dependencies.
    has_supplied_content_type = bool(request.headers.getlist("content-type"))
    expects_json = data or (
        request.method in _JSON_MUTATION_METHODS and has_supplied_content_type
    )
    if expects_json and not _has_valid_json_headers(request.headers):
        await error_response(
            request,
            415,
            ErrorCode.UNSUPPORTED_MEDIA_TYPE,
            "Unsupported media type.",
        )(scope, receive, send)
        return False
    if data:
        try:
            parse_strict_json(data)
        except (ValueError, UnicodeDecodeError, RecursionError):
            await error_response(request, 400, ErrorCode.BAD_REQUEST, "Invalid JSON.")(
                scope, receive, send
            )
            return False
    return True


class _Admission:
    def __init__(self, app: ASGIApp, runtime: Runtime) -> None:
        self.app = app
        self.runtime = runtime

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope)
        config = self.runtime.settings.security
        quota: dict[str, str] = {}
        if request.url.path not in _PROBES:
            peer = scope.get("client")
            try:
                identity = str(ipaddress.ip_address(peer[0])) if peer else "unknown"
            except ValueError:
                identity = "unknown"
            status, quota = await rate_limit(self.runtime, "ip", identity)
            if status:
                code = (
                    ErrorCode.RATE_LIMIT_EXCEEDED
                    if status == 429
                    else ErrorCode.SERVICE_UNAVAILABLE
                )
                message = (
                    "Too many requests." if status == 429 else "Service unavailable."
                )
                await error_response(request, status, code, message, headers=quota)(
                    scope, receive, send
                )
                return
        try:
            data = await _read_body(
                request.headers,
                receive,
                config.max_request_body_bytes,
                config.body_read_timeout_seconds,
            )
        except _RequestRejected as exc:
            await error_response(
                request, exc.status, exc.code, exc.message, headers=quota
            )(scope, receive, send)
            return
        if data is None:
            return
        if not await _validate_v1_payload(request, data, scope, receive, send):
            return

        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": data, "more_body": False}
            return await receive()

        async def add_quota(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                combined = request.scope.get("state", {}).get("tenant_quota", quota)
                for name, value in combined.items():
                    if name.lower() in _QUOTA_HEADERS:
                        headers.setdefault(name, value)
            await send(message)

        await self.app(scope, replay, add_quota)


class _ObservedPolicy:
    def __init__(self, app: ASGIApp, runtime: Runtime) -> None:
        self.runtime = runtime
        self.app = CORSMiddleware(
            _Admission(app, runtime),
            allow_origins=runtime.settings.app.cors_origins,
            allow_methods=_CORS_ALLOWED_METHODS,
            allow_headers=[
                "Authorization",
                "Content-Type",
                "Idempotency-Key",
                "If-Match",
                "X-Request-ID",
            ],
            expose_headers=[
                "X-Request-ID",
                "X-RateLimit-Limit",
                "X-RateLimit-Remaining",
                "X-RateLimit-Reset",
                "Retry-After",
                "ETag",
                "Location",
            ],
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        started = monotonic()
        status = 500
        telemetry = self.runtime.telemetry
        method = scope["method"] if scope["method"] in _METHODS else "OTHER"

        async def observe(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        with telemetry.tracer.start_as_current_span(
            "http.request", record_exception=False, set_status_on_exception=False
        ) as span:
            try:
                request = Request(scope)
                if not _allowed_host(
                    request.headers, self.runtime.settings.app.allowed_hosts
                ):
                    structlog.get_logger().warning(
                        "request_rejected_host", method=method
                    )
                    await error_response(
                        request, 400, ErrorCode.BAD_REQUEST, "Invalid Host header."
                    )(scope, receive, observe)
                else:
                    await self.app(scope, receive, observe)
            finally:
                route = getattr(scope.get("route"), "path", "unmatched")
                elapsed = monotonic() - started
                telemetry.requests.labels(
                    method, route, str(status // 100) + "xx"
                ).inc()
                telemetry.latency.labels(method, route).observe(elapsed)
                span.set_attributes(
                    {
                        "http.request.method": method,
                        "http.route": route,
                        "http.response.status_code": status,
                    }
                )
                structlog.get_logger().info(
                    "http_request",
                    method=method,
                    route=route,
                    status=status,
                    duration_seconds=elapsed,
                )


class RuntimeHTTP:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self.runtime: Runtime | None = None
        self.stack: ASGIApp = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        runtime = request_runtime(Request(scope))
        if runtime is not self.runtime:
            stack: ASGIApp = SecurityHeadersMiddleware(
                CorrelationID(UnhandledErrors(_ObservedPolicy(self.app, runtime)))
            )
            if runtime.settings.security.trusted_proxies:
                # Both signatures implement ASGI 3 with different scope annotations.
                stack = cast(
                    "ASGIApp",
                    ProxyHeadersMiddleware(
                        cast("ASGI3Application", stack),
                        trusted_hosts=list(runtime.settings.security.trusted_proxies),
                    ),
                )
            self.stack = stack
            self.runtime = runtime
        await self.stack(scope, receive, send)
