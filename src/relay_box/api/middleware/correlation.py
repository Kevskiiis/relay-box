"""Attach a bounded correlation identifier to HTTP responses and logs."""

import re

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from structlog.contextvars import bound_contextvars

from relay_box.core.ids import new_request_id

_REQUEST_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", re.ASCII)


class CorrelationID:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        supplied = Headers(scope=scope).getlist("x-request-id")
        request_id = (
            supplied[0]
            if len(supplied) == 1 and _REQUEST_ID.fullmatch(supplied[0])
            else new_request_id()
        )
        scope.setdefault("state", {})["request_id"] = request_id

        async def attach_header(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)

        with bound_contextvars(correlation_id=request_id):
            await self.app(scope, receive, attach_header)
