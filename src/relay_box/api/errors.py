"""Public error response contract and HTTP boundary exception handlers."""

from collections.abc import Mapping
from http import HTTPStatus
from traceback import TracebackException
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, JsonValue
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from relay_box.core.error_codes import ErrorCode
from relay_box.core.exceptions import AppError
from relay_box.core.ids import new_request_id

_HTTP_CODES = {
    400: ErrorCode.BAD_REQUEST,
    401: ErrorCode.UNAUTHORIZED,
    403: ErrorCode.FORBIDDEN,
    404: ErrorCode.NOT_FOUND,
    405: ErrorCode.METHOD_NOT_ALLOWED,
    408: ErrorCode.REQUEST_TIMEOUT,
    409: ErrorCode.CONFLICT,
    412: ErrorCode.PRECONDITION_FAILED,
    413: ErrorCode.PAYLOAD_TOO_LARGE,
    415: ErrorCode.UNSUPPORTED_MEDIA_TYPE,
    422: ErrorCode.VALIDATION_ERROR,
    428: ErrorCode.PRECONDITION_REQUIRED,
    429: ErrorCode.RATE_LIMIT_EXCEEDED,
    503: ErrorCode.SERVICE_UNAVAILABLE,
}


class ErrorResponse(BaseModel):
    code: ErrorCode
    message: str
    request_id: str
    details: dict[str, JsonValue]


def error_response(
    request: Request,
    status: int,
    code: ErrorCode,
    message: str,
    details: dict[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    request_id: str = getattr(request.state, "request_id", None) or new_request_id()
    payload = ErrorResponse(
        code=code, message=message, request_id=request_id, details=details or {}
    )
    return JSONResponse(
        payload.model_dump(mode="json"), status_code=status, headers=headers
    )


async def _app_error(request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, AppError):
        raise exc
    headers: dict[str, str] | None = (
        {"Retry-After": "1"} if exc.status_code == 429 else None
    )
    return error_response(
        request, exc.status_code, exc.code, exc.message, exc.details, headers=headers
    )


async def _validation_error(request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, RequestValidationError):
        raise exc
    # Never echo input values, custom messages, or untrusted field names.
    issues = [
        {"source": issue["loc"][0] if issue["loc"] else "request"}
        for issue in exc.errors()
    ]
    return error_response(
        request,
        422,
        ErrorCode.VALIDATION_ERROR,
        "Request validation failed.",
        {"errors": issues},
    )


async def _http_error(request: Request, exc: Exception) -> JSONResponse:
    if not isinstance(exc, HTTPException):
        raise exc
    if exc.status_code >= 500:
        message = (
            "Service unavailable."
            if exc.status_code == 503
            else "Internal server error."
        )
    else:
        try:
            message = HTTPStatus(exc.status_code).phrase
        except ValueError:
            message = "Request failed."
    code = _HTTP_CODES.get(
        exc.status_code,
        ErrorCode.INTERNAL_ERROR if exc.status_code >= 500 else ErrorCode.HTTP_ERROR,
    )
    return error_response(request, exc.status_code, code, message, headers=exc.headers)


class UnhandledErrors:
    """Return a safe 500 before server middleware can log raw exception data."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = False

        async def watch_start(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, receive, watch_start)
        except Exception as exc:  # noqa: BLE001 - Last-resort HTTP error boundary.
            trace = TracebackException.from_exception(exc, capture_locals=False)
            structlog.get_logger().error(
                "unhandled_request_error",
                exception_type=type(exc).__name__,
                traceback=[
                    {
                        "file": frame.filename,
                        "line": frame.lineno,
                        "function": frame.name,
                    }
                    for frame in trace.stack
                ],
            )
            if started:
                raise RuntimeError("Request failed after response start") from None
            response = error_response(
                Request(scope), 500, ErrorCode.INTERNAL_ERROR, "Internal server error."
            )
            await response(scope, receive, send)


def register_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(AppError, _app_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.add_exception_handler(HTTPException, _http_error)
