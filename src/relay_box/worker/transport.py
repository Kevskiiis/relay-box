"""Make a single HTTPS request through an approved, pinned socket destination."""

import asyncio
import ipaddress
import socket
import ssl
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx

from relay_box.core.security import sign_webhook
from relay_box.core.url_policy import is_public_ip_address

Resolver = Callable[[str], Awaitable[Sequence[str]]]


class DestinationDenied(ValueError):
    """Destination is outside the public HTTPS policy."""


_public_address = is_public_ip_address


async def _resolve(host: str) -> Sequence[str]:
    answers = await asyncio.get_running_loop().getaddrinfo(
        host, 443, type=socket.SOCK_STREAM
    )
    return [str(answer[4][0]) for answer in answers]


@dataclass(frozen=True, slots=True)
class DeliveryResponse:
    status: int
    snippet: bytes


class OutboundHTTPS:
    def __init__(self, resolver: Resolver = _resolve) -> None:
        self._resolve = resolver
        self._ssl = ssl.create_default_context()

    async def send(
        self,
        destination: str,
        body: bytes,
        secret: bytes,
        delivery_id: str,
        *,
        now: datetime | None = None,
        previous: bytes | None = None,
        grace_until: datetime | None = None,
    ) -> DeliveryResponse:
        if (
            any(ord(char) < 33 for char in destination)
            or "#" in destination
            or "\\" in destination
        ):
            raise DestinationDenied("destination must be an unambiguous HTTPS URL")
        try:
            url = httpx.URL(destination)
        except httpx.InvalidURL:
            raise DestinationDenied("invalid HTTPS destination") from None
        if (
            url.scheme != "https"
            or url.port not in (443, None)
            or url.userinfo
            or not url.host
        ):
            raise DestinationDenied(
                "only public HTTPS destinations on port 443 are allowed"
            )
        hostname = url.raw_host.decode("ascii")
        literal = False
        try:
            ipaddress.ip_address(hostname)
            literal = True
        except ValueError:
            pass
        async with asyncio.timeout(5):
            addresses = [hostname] if literal else await self._resolve(hostname)
            if not addresses or not all(
                _public_address(address) for address in addresses
            ):
                raise DestinationDenied(
                    "destination does not resolve exclusively to public addresses"
                )
            # HTTPX connects to the numerical URL; httpcore uses the original TLS name.
            pinned = url.copy_with(host=str(ipaddress.ip_address(addresses[0])))
            host_header = f"[{hostname}]" if ":" in hostname else hostname
            headers = sign_webhook(
                body,
                now or datetime.now(UTC),
                secret,
                previous=previous,
                grace_until=grace_until,
            )
            headers.update(
                {
                    "Host": host_header,
                    "Content-Type": "application/json",
                    "Accept-Encoding": "identity",
                    "X-Webhook-Delivery": delivery_id,
                }
            )
            async with (
                httpx.AsyncClient(
                    verify=self._ssl,
                    trust_env=False,
                    follow_redirects=False,
                    timeout=httpx.Timeout(3.0, connect=2.0),
                    limits=httpx.Limits(max_connections=1, max_keepalive_connections=0),
                ) as client,
                client.stream(
                    "POST",
                    pinned,
                    content=body,
                    headers=headers,
                    extensions={"sni_hostname": hostname},
                ) as response,
            ):
                async for chunk in response.aiter_raw(chunk_size=2048):
                    return DeliveryResponse(response.status_code, chunk)
                return DeliveryResponse(response.status_code, b"")
