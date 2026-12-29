import hmac
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from cryptography.exceptions import InvalidTag

from relay_box.core.security import (
    SecretCipher,
    api_key_digest,
    generate_api_key,
    matches_api_key,
    sign_webhook,
    verify_webhook,
)


def test_signing_exact_bytes_and_rotation() -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    stamp = int(now.timestamp())
    body = b'{"x": 1}\n'
    active, previous = b"new", b"old"
    signed = sign_webhook(
        body, now, active, previous=previous, grace_until=now + timedelta(seconds=1)
    )
    signature = signed["X-Webhook-Signature"]
    expected = hmac.digest(active, f"{stamp}.".encode("ascii") + body, "sha256").hex()
    assert signature.startswith(f"t={stamp},v1={expected},v1=")
    assert verify_webhook(body, stamp, signature, previous, now=now)
    assert not verify_webhook(body.rstrip(), stamp, signature, previous, now=now)
    assert not verify_webhook(
        body, stamp, signature, active, now=now + timedelta(seconds=301)
    )
    assert (
        sign_webhook(body, now, active, previous=previous, grace_until=now)[
            "X-Webhook-Signature"
        ].count("v1=")
        == 1
    )


def test_secret_context_rotation_and_tamper_detection() -> None:
    before = SecretCipher({"old": b"x" * 32}, "old")
    after = SecretCipher({"old": b"x" * 32, "current": b"y" * 32}, "current")
    sealed = before.encrypt(b"credential", b"tenant/endpoint")
    assert after.decrypt(sealed, b"tenant/endpoint") == b"credential"
    assert after.encrypt(b"credential", b"tenant/endpoint").key_id == "current"
    with pytest.raises(InvalidTag):
        after.decrypt(sealed, b"other-tenant/endpoint")
    with pytest.raises(InvalidTag):
        after.decrypt(
            replace(sealed, ciphertext=sealed.ciphertext[:-1]), b"tenant/endpoint"
        )
    api_key = generate_api_key()
    assert matches_api_key(api_key, api_key_digest(api_key))
    assert not matches_api_key(generate_api_key(), api_key_digest(api_key))
