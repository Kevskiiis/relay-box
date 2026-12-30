"""Shared v1 input validation and strict JSON parsing helpers."""

import json
import re

MAX_EVENT_TYPE_LENGTH = 128
MAX_IDEMPOTENCY_KEY_LENGTH = 128
MAX_SUBSCRIPTIONS_PER_ENDPOINT = 100
MAX_PAGE_SIZE = 100
DEFAULT_PAGE_SIZE = 25
MAX_RESPONSE_SNIPPET_BYTES = 2048
MAX_JSON_DEPTH = 32
MAX_JSON_KEY_LENGTH = 256
MAX_JSON_COLLECTION_SIZE = 1000

EVENT_TYPE_PATTERN = re.compile(r"[a-z0-9]+(?:[._-][a-z0-9]+)*\Z", re.ASCII)


def is_valid_event_type(value: str) -> bool:
    """Return True if value matches the v1 event-type grammar."""
    return (
        1 <= len(value) <= MAX_EVENT_TYPE_LENGTH
        and EVENT_TYPE_PATTERN.fullmatch(value) is not None
    )


def validate_event_type(value: str) -> str:
    if not is_valid_event_type(value):
        raise ValueError("invalid event type")
    return value


def validate_subscriptions(events: list[str]) -> list[str]:
    """Validate and normalize a deduplicated endpoint subscription list."""
    if not 1 <= len(events) <= MAX_SUBSCRIPTIONS_PER_ENDPOINT:
        raise ValueError("invalid subscriptions")
    for event_name in events:
        if not isinstance(event_name, str) or (
            event_name != "*" and not is_valid_event_type(event_name)
        ):
            raise ValueError("invalid subscriptions")
    return sorted(set(events))


def is_valid_visible_ascii_header(value: str, *, max_length: int = 128) -> bool:
    """Return True when value consists solely of bounded visible ASCII characters."""
    return 1 <= len(value) <= max_length and all(
        33 <= ord(char) <= 126 for char in value
    )


def reject_duplicate_json_keys(
    pairs: list[tuple[str, object]],
) -> dict[str, object]:
    """JSON object_pairs_hook that rejects ambiguous duplicate keys."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def reject_json_constant(_value: str) -> None:
    """JSON parse_constant hook that rejects NaN, Infinity, and -Infinity."""
    raise ValueError("invalid JSON constant")


def _validate_json_bounds(root: object) -> None:
    """Enforce bounded depth, key length, and container size without recursion."""
    stack: list[tuple[object, int]] = [(root, 1)]
    while stack:
        node, depth = stack.pop()
        if isinstance(node, dict):
            if depth > MAX_JSON_DEPTH or len(node) > MAX_JSON_COLLECTION_SIZE:
                raise ValueError("JSON structure exceeds allowed bounds")
            for key, value in node.items():
                if not isinstance(key, str) or len(key) > MAX_JSON_KEY_LENGTH:
                    raise ValueError("JSON key exceeds allowed length")
                if isinstance(value, (dict, list)):
                    stack.append((value, depth + 1))
        elif isinstance(node, list):
            if depth > MAX_JSON_DEPTH or len(node) > MAX_JSON_COLLECTION_SIZE:
                raise ValueError("JSON structure exceeds allowed bounds")
            for item in node:
                if isinstance(item, (dict, list)):
                    stack.append((item, depth + 1))


def parse_strict_json(raw: bytes) -> object:
    """Parse UTF-8 JSON rejecting duplicate keys, non-finite constants, and unbounded nesting."""
    parsed = json.loads(
        raw,
        object_pairs_hook=reject_duplicate_json_keys,
        parse_constant=reject_json_constant,
    )
    _validate_json_bounds(parsed)
    return parsed
