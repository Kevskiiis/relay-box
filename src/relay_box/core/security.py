"""Credential, signing and authenticated-encryption primitives."""

import base64
import hashlib
import hmac
import json
import re
import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

_SIGNATURE_HEX = re.compile(r"v1=[0-9a-f]{64}", re.ASCII)


def generate_api_key() -> str:
    return f"rb_{secrets.token_urlsafe(32)}"


def api_key_digest(key: str) -> bytes:
    return hashlib.sha256(key.encode("utf-8")).digest()


def matches_api_key(key: str, expected_digest: bytes) -> bool:
    return hmac.compare_digest(api_key_digest(key), expected_digest)


@dataclass(frozen=True, slots=True)
class EncryptedSecret:
    key_id: str
    nonce: bytes
    ciphertext: bytes
    format_version: int = 1


class SecretCipher:
    """Rotate by changing the active ID while retaining old decryption keys."""

    def __init__(self, keys: Mapping[str, bytes], active_key_id: str) -> None:
        if active_key_id not in keys or any(len(key) != 32 for key in keys.values()):
            raise ValueError("secret encryption requires an active 256-bit key")
        self._keys = {name: AESGCM(key) for name, key in keys.items()}
        self._active = active_key_id

    @staticmethod
    def _context(key_id: str, context: bytes) -> bytes:
        encoded = key_id.encode("utf-8")
        return (
            b"relay-box/secret/v1\x00"
            + len(encoded).to_bytes(4, "big")
            + encoded
            + context
        )

    def encrypt(self, secret: bytes, context: bytes) -> EncryptedSecret:
        if not context:
            raise ValueError("tenant and endpoint context is required")
        nonce = secrets.token_bytes(12)
        sealed = self._keys[self._active].encrypt(
            nonce, secret, self._context(self._active, context)
        )
        return EncryptedSecret(self._active, nonce, sealed)

    def decrypt(self, sealed: EncryptedSecret, context: bytes) -> bytes:
        if sealed.format_version != 1 or sealed.key_id not in self._keys:
            raise ValueError("unsupported secret format or key ID")
        return self._keys[sealed.key_id].decrypt(
            sealed.nonce, sealed.ciphertext, self._context(sealed.key_id, context)
        )


def _signature(body: bytes, timestamp: int, secret: bytes) -> str:
    return hmac.new(
        secret, f"{timestamp}.".encode("ascii") + body, "sha256"
    ).hexdigest()


def sign_webhook(
    body: bytes,
    now: datetime,
    secret: bytes,
    *,
    previous: bytes | None = None,
    grace_until: datetime | None = None,
) -> dict[str, str]:
    if now.utcoffset() is None or (grace_until and grace_until.utcoffset() is None):
        raise ValueError("signature timestamps must be timezone-aware")
    timestamp = int(now.timestamp())
    signatures = [f"t={timestamp}", f"v1={_signature(body, timestamp, secret)}"]
    if previous is not None and grace_until is not None and now < grace_until:
        signatures.append(f"v1={_signature(body, timestamp, previous)}")
    return {
        "X-Webhook-Timestamp": str(timestamp),
        "X-Webhook-Signature": ",".join(signatures),
    }


def verify_webhook(
    body: bytes, timestamp: int, signatures: str, secret: bytes, *, now: datetime
) -> bool:
    if now.utcoffset() is None or abs(now.timestamp() - timestamp) > 300:
        return False
    if len(signatures) > 160:
        return False
    stamp, *digests = signatures.split(",")
    if stamp != f"t={timestamp}" or not 1 <= len(digests) <= 2:
        return False
    expected = f"v1={_signature(body, timestamp, secret)}"
    if any(_SIGNATURE_HEX.fullmatch(value) is None for value in digests):
        return False
    matches = [hmac.compare_digest(expected, value) for value in digests]
    return any(matches)


def encode_cursor(
    cursor_key: bytes, binding: Sequence[Any], position: Sequence[Any]
) -> str:
    """Encode an HMAC-authenticated opaque pagination cursor bound to query scope."""
    if len(cursor_key) < 32:
        raise ValueError("cursor key must be at least 32 bytes")
    data = json.dumps([list(binding), list(position)], separators=(",", ":")).encode(
        "utf-8"
    )
    signature = hmac.digest(cursor_key, data, "sha256")
    return base64.urlsafe_b64encode(data + signature).decode("ascii").rstrip("=")


def decode_cursor(
    cursor_key: bytes, token: str, expected_binding: Sequence[Any]
) -> list[Any]:
    """Verify and decode an opaque pagination cursor, raising ValueError on tampering."""
    if len(cursor_key) < 32:
        raise ValueError("cursor key must be at least 32 bytes")
    if not token or len(token) > 1024:
        raise ValueError("invalid cursor length")
    padded = token + "=" * (-len(token) % 4)
    try:
        raw = base64.b64decode(padded, altchars=b"-_", validate=True)
    except ValueError as exc:
        raise ValueError("invalid cursor encoding") from exc
    if len(raw) <= 32:
        raise ValueError("invalid cursor payload")
    data, signature = raw[:-32], raw[-32:]
    expected_signature = hmac.digest(cursor_key, data, "sha256")
    if not hmac.compare_digest(signature, expected_signature):
        raise ValueError("invalid cursor signature")
    try:
        decoded = json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError("invalid cursor json") from exc
    if not isinstance(decoded, list) or len(decoded) != 2:
        raise ValueError("invalid cursor structure")
    actual_binding, position = decoded
    if actual_binding != list(expected_binding) or not isinstance(position, list):
        raise ValueError("cursor scope mismatch")
    return position
