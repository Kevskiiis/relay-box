"""Pure public-address and HTTPS destination policy helpers.

Shared by endpoint registration (syntax/policy validation without DNS) and the
worker outbound transport (post-resolution IP validation).
"""

import ipaddress
from urllib.parse import urlsplit

MAX_DESTINATION_URL_LENGTH = 2048

_NON_PUBLIC_V4 = tuple(
    ipaddress.IPv4Network(block) for block in ("192.0.0.0/24", "192.88.99.0/24")
)
_PUBLIC_V6 = ipaddress.IPv6Network("2000::/3")
_NON_PUBLIC_V6 = tuple(
    ipaddress.IPv6Network(block) for block in ("2001::/23", "2002::/16", "3fff::/20")
)


def is_public_ip_address(value: str) -> bool:
    """Return True only when value is a globally routable unicast IP address."""
    try:
        address = ipaddress.ip_address(value)
    except ValueError:
        return False
    if not address.is_global or address.is_multicast or address.is_reserved:
        return False
    if isinstance(address, ipaddress.IPv6Address):
        return (
            address.scope_id is None
            and address.ipv4_mapped is None
            and address in _PUBLIC_V6
            and not any(address in block for block in _NON_PUBLIC_V6)
        )
    return not any(address in block for block in _NON_PUBLIC_V4)


def validate_destination_url(value: str) -> str:
    """Validate an HTTPS webhook destination URL without performing DNS lookup."""
    if (
        not value
        or len(value) > MAX_DESTINATION_URL_LENGTH
        or any(ord(char) < 33 or ord(char) > 126 for char in value)
        or "#" in value
        or "\\" in value
    ):
        raise ValueError("invalid destination")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        raise ValueError("invalid destination") from None
    hostname = parsed.hostname
    if (
        parsed.scheme != "https"
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or port not in (None, 443)
    ):
        raise ValueError("invalid destination")
    try:
        ipaddress.ip_address(hostname)
    except ValueError:
        lowered = hostname.lower()
        if lowered == "localhost" or lowered.endswith(".localhost"):
            raise ValueError("invalid destination") from None
    else:
        if not is_public_ip_address(hostname):
            raise ValueError("invalid destination")
    return value
