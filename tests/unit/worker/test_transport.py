import asyncio
from collections.abc import AsyncIterator, Sequence

import httpx
import pytest
from pytest import MonkeyPatch

from relay_box.worker.transport import DestinationDenied, OutboundHTTPS


def test_transport_pins_tls_target_and_does_not_follow_redirects(
    monkeypatch: MonkeyPatch,
) -> None:
    original_client = httpx.AsyncClient
    calls: list[httpx.Request] = []

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b"x" * 4096

    async def receiver(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(
            302, headers={"Location": "https://other.example"}, stream=Stream()
        )

    def client(**options: object) -> httpx.AsyncClient:
        assert options["trust_env"] is False
        assert options["follow_redirects"] is False
        return original_client(
            follow_redirects=False, transport=httpx.MockTransport(receiver)
        )

    async def resolver(hostname: str) -> Sequence[str]:
        assert hostname == "receiver.example"
        return ["93.184.216.34"]

    monkeypatch.setattr(httpx, "AsyncClient", client)
    result = asyncio.run(
        OutboundHTTPS(resolver).send(
            "https://receiver.example/hook", b"{}", b"secret", "delivery-id"
        )
    )
    assert result.status == 302 and len(result.snippet) == 2048
    assert len(calls) == 1
    assert calls[0].url.host == "93.184.216.34"
    assert calls[0].headers["Host"] == "receiver.example"
    assert calls[0].extensions["sni_hostname"] == "receiver.example"


def test_nonpublic_resolution_is_rejected_before_connecting() -> None:
    async def resolver(_hostname: str) -> Sequence[str]:
        return ["127.0.0.1"]

    with pytest.raises(DestinationDenied):
        asyncio.run(
            OutboundHTTPS(resolver).send(
                "https://receiver.example", b"{}", b"key", "id"
            )
        )
