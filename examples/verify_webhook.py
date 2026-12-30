"""Minimal receiver example: verify HMAC signatures and deduplicate delivery IDs."""

from datetime import UTC, datetime

from relay_box.core.security import sign_webhook, verify_webhook


def handle_webhook(
    *,
    raw_body: bytes,
    timestamp_header: str,
    signature_header: str,
    delivery_id: str,
    signing_secret: bytes,
    seen_delivery_ids: set[str],
    now: datetime | None = None,
) -> str:
    """Verify exact raw bytes before parsing JSON, then deduplicate by delivery ID."""
    try:
        timestamp = int(timestamp_header)
    except ValueError:
        return "rejected_bad_timestamp"

    if not verify_webhook(
        raw_body,
        timestamp,
        signature_header,
        signing_secret,
        now=now or datetime.now(UTC),
    ):
        return "rejected_invalid_signature"

    # Webhook delivery is at-least-once; persist delivery_id in your DB in production.
    if delivery_id in seen_delivery_ids:
        return "duplicate_ignored"
    seen_delivery_ids.add(delivery_id)
    return "processed"


def main() -> None:
    payload = b'{"id":"evt_1","type":"order.created","data":{"total":42}}'
    secret = b"example-receiver-signing-secret!"
    now = datetime.now(UTC)
    headers = sign_webhook(payload, now, secret)
    seen: set[str] = set()
    first = handle_webhook(
        raw_body=payload,
        timestamp_header=headers["X-Webhook-Timestamp"],
        signature_header=headers["X-Webhook-Signature"],
        delivery_id="11111111-1111-1111-1111-111111111111",
        signing_secret=secret,
        seen_delivery_ids=seen,
        now=now,
    )
    second = handle_webhook(
        raw_body=payload,
        timestamp_header=headers["X-Webhook-Timestamp"],
        signature_header=headers["X-Webhook-Signature"],
        delivery_id="11111111-1111-1111-1111-111111111111",
        signing_secret=secret,
        seen_delivery_ids=seen,
        now=now,
    )
    assert first == "processed"
    assert second == "duplicate_ignored"
    print(f"first={first} second={second}")


if __name__ == "__main__":
    main()
