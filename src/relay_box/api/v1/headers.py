"""Shared strict HTTP header validation for v1 routers."""

from fastapi import Request
from starlette.exceptions import HTTPException

from relay_box.core.validation import is_valid_visible_ascii_header


def require_header(request: Request, name: str, *, missing_status: int) -> str:
    """Return a single bounded visible-ASCII header value or raise HTTPException."""
    values = request.headers.getlist(name)
    if not values:
        raise HTTPException(missing_status)
    if len(values) != 1 or not is_valid_visible_ascii_header(values[0]):
        raise HTTPException(400)
    return values[0]


def require_idempotency_key(request: Request) -> str:
    return require_header(request, "idempotency-key", missing_status=400)


def require_if_match(request: Request) -> str:
    return require_header(request, "if-match", missing_status=428)


def is_json_content_type(request: Request) -> bool:
    values = request.headers.getlist("content-type")
    if len(values) != 1:
        return False
    return values[0].split(";", 1)[0].strip().lower() == "application/json"
