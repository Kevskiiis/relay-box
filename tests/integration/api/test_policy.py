import asyncio
import json
from collections.abc import AsyncIterator
from typing import Annotated
from uuid import uuid4

import httpx
from fastapi import Depends
from pytest import CaptureFixture, MonkeyPatch

from relay_box.api.auth import TenantContext, require_scope, require_tenant
from relay_box.apps.api import create_app, lifespan
from relay_box.core.security import api_key_digest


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


def test_owasp_hardening_and_audit_logs(
    monkeypatch: MonkeyPatch, capsys: CaptureFixture[str]
) -> None:
    monkeypatch.setenv("RELAY_BOX_APP__CORS_ORIGINS", '["https://ui.example"]')
    monkeypatch.setenv(
        "RELAY_BOX_OBSERVABILITY__METRICS_TOKEN", "metrics-only-test-token-value"
    )
    scoped_token = "rb_valid-limited-scope-token"

    class StaticResolver:
        async def resolve(self, key_digest: bytes) -> TenantContext | None:
            if key_digest == api_key_digest(scoped_token):
                return TenantContext("tenant-a", "cred-1", frozenset({"events:read"}))
            return None

    app = create_app(tenant_resolver=StaticResolver())

    @app.post("/v1/scope-check")
    async def scope_check(
        tenant: Annotated[TenantContext, Depends(require_tenant)],
    ) -> str:
        require_scope(tenant, "events:write")
        return tenant.tenant_id

    endpoint_id = uuid4()

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://localhost",
            ) as client,
        ):
            # Stricter CSP on API responses
            health = await client.get("/healthz")
            assert (
                health.headers["Content-Security-Policy"]
                == "default-src 'none'; frame-ancestors 'none'"
            )

            # Invalid host emits audit warning
            bad_host = await client.get("/", headers={"Host": "evil.example"})
            assert bad_host.status_code == 400

            # CORS allows POST/PATCH and denies PUT/DELETE
            for method, expected in (
                ("POST", 200),
                ("PATCH", 200),
                ("PUT", 400),
                ("DELETE", 400),
            ):
                preflight = await client.options(
                    "/v1/events",
                    headers={
                        "Origin": "https://ui.example",
                        "Access-Control-Request-Method": method,
                    },
                )
                assert preflight.status_code == expected

            # Credential-like query parameters are rejected without logging value
            query_secret = await client.get(
                "/v1/events?api_key=must-never-appear-in-logs",
                headers={"X-Request-ID": "req-qsecret"},
            )
            assert query_secret.status_code == 400
            assert query_secret.headers["X-Frame-Options"] == "DENY"

            # Unexpected non-JSON body on bodyless routes returns 400 (not 415)
            for path in (
                f"/v1/endpoints/{endpoint_id}/rotate-secret",
                f"/v1/deliveries/{endpoint_id}/replay",
            ):
                unexpected = await client.post(
                    path,
                    content=b"unexpected",
                    headers={"Content-Type": "text/plain"},
                )
                assert unexpected.status_code == 400

            # Empty body with explicit non-JSON Content-Type returns 415
            empty_wrong_ct = await client.post(
                "/v1/endpoints",
                content=b"",
                headers={"Content-Type": "text/plain"},
            )
            assert empty_wrong_ct.status_code == 415

            # Auth failure and scope denial emit structured audit events
            bad_auth = await client.post(
                "/v1/scope-check",
                headers={
                    "Authorization": "Bearer rb_wrong-secret-token",
                    "X-Request-ID": "req-authfail",
                },
            )
            assert bad_auth.status_code == 401

            denied = await client.post(
                "/v1/scope-check",
                headers={
                    "Authorization": f"Bearer {scoped_token}",
                    "X-Request-ID": "req-authzdeny",
                },
            )
            assert denied.status_code == 403

            metrics_denied = await client.get(
                "/metrics",
                headers={
                    "Authorization": "Bearer wrong-metrics-token",
                    "X-Request-ID": "req-metricsdeny",
                },
            )
            assert metrics_denied.status_code == 401

    asyncio.run(check())

    raw_output = capsys.readouterr().out
    assert "must-never-appear-in-logs" not in raw_output
    assert "rb_wrong-secret-token" not in raw_output
    assert scoped_token not in raw_output
    assert "wrong-metrics-token" not in raw_output

    events = [json.loads(line) for line in raw_output.splitlines()]
    event_names = {entry["event"] for entry in events}
    assert {
        "request_rejected_host",
        "query_secret_rejected",
        "auth_failed",
        "authz_denied",
        "metrics_auth_failed",
    } <= event_names
    by_event = {entry["event"]: entry for entry in events}
    assert by_event["auth_failed"]["correlation_id"] == "req-authfail"
    assert by_event["auth_failed"]["reason"] == "invalid_or_revoked"
    assert by_event["authz_denied"]["correlation_id"] == "req-authzdeny"
    assert by_event["metrics_auth_failed"]["correlation_id"] == "req-metricsdeny"
    assert by_event["query_secret_rejected"]["correlation_id"] == "req-qsecret"
