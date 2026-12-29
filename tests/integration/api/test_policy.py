import asyncio
from collections.abc import AsyncIterator
from typing import Annotated

import httpx
from fastapi import Depends
from pytest import MonkeyPatch

from relay_box.api.auth import TenantContext, require_tenant
from relay_box.apps.api import create_app, lifespan


def test_http_policy(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setenv("RELAY_BOX_SECURITY__MAX_REQUEST_BODY_BYTES", "12")
    monkeypatch.setenv("RELAY_BOX_SECURITY__TRUSTED_PROXIES", '["10.0.0.2"]')
    monkeypatch.setenv("RELAY_BOX_APP__CORS_ORIGINS", '["https://ui.example"]')
    monkeypatch.setenv(
        "RELAY_BOX_OBSERVABILITY__METRICS_TOKEN", "metrics-only-test-token-value"
    )
    app = create_app()

    @app.post("/private")
    async def private(tenant: Annotated[TenantContext, Depends(require_tenant)]) -> str:
        return tenant.tenant_id

    async def chunks() -> AsyncIterator[bytes]:
        yield b"first part"
        yield b"second part"

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, client=("192.0.2.1", 1234)),
                base_url="http://localhost",
            ) as client,
        ):
            rejected = await client.get("/", headers={"Host": "wrong.example"})
            assert (
                rejected.status_code == 400 and rejected.json()["code"] == "BAD_REQUEST"
            )
            assert rejected.headers["X-Frame-Options"] == "DENY"
            spoofed = await client.get(
                "/healthz", headers={"X-Forwarded-Proto": "https"}
            )
            assert "Strict-Transport-Security" not in spoofed.headers
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, client=("10.0.0.2", 1234)),
                base_url="http://localhost",
            ) as proxy:
                trusted = await proxy.get(
                    "/healthz", headers={"X-Forwarded-Proto": "https"}
                )
                assert "Strict-Transport-Security" in trusted.headers
            denied = await client.post("/private")
            assert (
                denied.status_code == 401
                and denied.headers["WWW-Authenticate"] == "Bearer"
            )
            too_large = await client.post("/private", content=chunks())
            assert (
                too_large.status_code == 413
                and too_large.json()["code"] == "PAYLOAD_TOO_LARGE"
            )
            duplicate = await client.get(
                "/", headers=[("X-Request-ID", "a"), ("X-Request-ID", "b")]
            )
            assert duplicate.headers["X-Request-ID"].startswith("req_")
            for origin, expected in [
                ("https://ui.example", 200),
                ("https://wrong.example", 400),
            ]:
                preflight = await client.options(
                    "/private",
                    headers={"Origin": origin, "Access-Control-Request-Method": "POST"},
                )
                assert preflight.status_code == expected
                assert ("Access-Control-Allow-Origin" in preflight.headers) is (
                    expected == 200
                )
            assert (await client.get("/metrics")).status_code == 401
            metrics = await client.get(
                "/metrics",
                headers={"Authorization": "Bearer metrics-only-test-token-value"},
            )
            assert (
                metrics.status_code == 200
                and "relay_http_requests_total" in metrics.text
            )
            assert (await client.get("/readyz")).status_code == 503
            assert (await client.get("/healthz")).status_code == 200

    asyncio.run(check())


def test_explicit_limiter_fails_closed_without_cluster(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("RELAY_BOX_RATE_LIMIT__ENABLED", "true")
    app = create_app()

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            rejected = await client.get("/")
            assert rejected.status_code == 503
            assert rejected.json()["code"] == "SERVICE_UNAVAILABLE"
            assert (await client.get("/healthz")).status_code == 200

    asyncio.run(check())


def test_versioned_json_admission() -> None:
    app = create_app()

    @app.post("/v1/admission-test")
    async def admission_test() -> dict[str, bool]:
        return {"ok": True}

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://localhost",
            ) as client,
        ):
            headers = {"Content-Type": "application/json"}
            duplicate = await client.post(
                "/v1/admission-test", content=b'{"x":1,"x":2}', headers=headers
            )
            assert duplicate.status_code == 400
            nonfinite = await client.post(
                "/v1/admission-test", content=b'{"x":NaN}', headers=headers
            )
            assert nonfinite.status_code == 400
            wrong_type = await client.post(
                "/v1/admission-test",
                content=b"{}",
                headers={"Content-Type": "text/plain"},
            )
            assert wrong_type.status_code == 415
            valid = await client.post("/v1/admission-test", json={"x": 1})
            assert valid.status_code == 200

    asyncio.run(check())
