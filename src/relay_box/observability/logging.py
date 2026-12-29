"""Structured stdout logging and recursive credential redaction."""

import logging
import sys
from collections.abc import Mapping
from typing import Any

import structlog
from structlog.typing import EventDict, WrappedLogger

from relay_box.config.version import APP_VERSION

_SENSITIVE = {
    "authorization",
    "cookie",
    "set_cookie",
    "api_key",
    "secret",
    "signing_secret",
    "previous_secret",
    "secret_keys",
    "cursor_key",
    "key_digest",
    "password",
    "token",
    "x_webhook_signature",
    "signature",
    "dsn",
    "payload",
    "body",
    "response_snippet",
}


def _redact(value: Any) -> Any:
    if isinstance(value, Mapping):
        result: dict[Any, Any] = {}
        for key, item in value.items():
            name = str(key).lower().replace("-", "_")
            sensitive = name in _SENSITIVE or any(
                name.endswith(f"_{field}") for field in _SENSITIVE
            )
            result[key] = "[REDACTED]" if sensitive else _redact(item)
        return result
    if isinstance(value, (tuple, list)):
        return [_redact(item) for item in value]
    return value


def _add_service_fields(
    logger: WrappedLogger, method: str, event: EventDict
) -> EventDict:
    event["service_version"] = APP_VERSION
    event.setdefault("correlation_id", None)
    return event


def _redact_event(logger: WrappedLogger, method: str, event: EventDict) -> EventDict:
    return dict(_redact(event))


def configure_logging(level: str) -> None:
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _add_service_fields,
            _redact_event,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping()[level]
        ),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
    )
