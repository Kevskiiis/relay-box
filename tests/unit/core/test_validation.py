import pytest

from relay_box.core.security import decode_cursor, encode_cursor
from relay_box.core.validation import (
    is_valid_event_type,
    is_valid_visible_ascii_header,
    parse_strict_json,
    validate_subscriptions,
)


def test_event_type_and_subscription_validation() -> None:
    assert is_valid_event_type("order.created")
    assert is_valid_event_type("invoice_paid-v2")
    assert not is_valid_event_type("Order.Created")
    assert not is_valid_event_type("*")
    assert not is_valid_event_type("a" * 129)
    assert validate_subscriptions(["order.created", "*", "order.created"]) == [
        "*",
        "order.created",
    ]
    with pytest.raises(ValueError):
        validate_subscriptions([])
    with pytest.raises(ValueError):
        validate_subscriptions(["event.one"] * 101)


def test_header_and_strict_json_validation() -> None:
    assert is_valid_visible_ascii_header("idem-key-123")
    assert not is_valid_visible_ascii_header("")
    assert not is_valid_visible_ascii_header("has space")
    assert not is_valid_visible_ascii_header("x" * 129)
    assert parse_strict_json(b'{"ok": true}') == {"ok": True}
    with pytest.raises(ValueError):
        parse_strict_json(b'{"a":1,"a":2}')
    with pytest.raises(ValueError):
        parse_strict_json(b'{"a":NaN}')
    with pytest.raises(ValueError):
        parse_strict_json(b'{"a":Infinity}')


def test_strict_json_enforces_depth_key_and_collection_bounds() -> None:
    deep = ("[" * 33) + "1" + ("]" * 33)
    with pytest.raises(ValueError, match="bounds"):
        parse_strict_json(deep.encode("ascii"))

    valid_deep = ("[" * 32) + "1" + ("]" * 32)
    assert isinstance(parse_strict_json(valid_deep.encode("ascii")), list)

    long_key = '{"' + ("k" * 257) + '": 1}'
    with pytest.raises(ValueError, match="key"):
        parse_strict_json(long_key.encode("ascii"))

    wide_array = "[" + ",".join("0" for _ in range(1001)) + "]"
    with pytest.raises(ValueError, match="bounds"):
        parse_strict_json(wide_array.encode("ascii"))


def test_cursor_hmac_binding_and_tamper_detection() -> None:
    key = b"k" * 32
    token = encode_cursor(key, ["v1/deliveries", "tenant-a"], ["2026-01-01", "id-1"])
    assert decode_cursor(key, token, ["v1/deliveries", "tenant-a"]) == [
        "2026-01-01",
        "id-1",
    ]
    with pytest.raises(ValueError):
        decode_cursor(key, token, ["v1/deliveries", "tenant-b"])
    with pytest.raises(ValueError):
        decode_cursor(b"z" * 32, token, ["v1/deliveries", "tenant-a"])
    tampered = token[:-1] + ("A" if token[-1] != "A" else "B")
    with pytest.raises(ValueError):
        decode_cursor(key, tampered, ["v1/deliveries", "tenant-a"])
