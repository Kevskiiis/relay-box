"""ASGI contract tests for v1 API routes, scopes, headers, idempotency, and redaction."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from relay_box.api.auth import TenantContext
from relay_box.apps.api import create_app, lifespan
from relay_box.core.security import api_key_digest
from relay_box.modules.deliveries import (
    DeliveryAttemptPage,
    DeliveryAttemptView,
    DeliveryError,
    DeliveryPage,
    DeliveryView,
    ReplayResult,
)
from relay_box.modules.endpoints import (
    EndpointError,
    EndpointMutationResult,
    EndpointPage,
    EndpointView,
)
from relay_box.modules.events import (
    AcceptedEvent,
    BacklogFull,
    EventConflict,
    EventMetadata,
)


class StubResolver:
    def __init__(self, principals: dict[str, TenantContext]) -> None:
        self._by_digest = {
            api_key_digest(token): ctx for token, ctx in principals.items()
        }

    async def resolve(self, key_digest: bytes) -> TenantContext | None:
        return self._by_digest.get(key_digest)


def _assert_security_headers(response: httpx.Response) -> None:
    assert response.headers["Cache-Control"] == "no-store"
    assert (
        response.headers["Content-Security-Policy"]
        == "default-src 'none'; frame-ancestors 'none'"
    )
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert response.headers["X-Frame-Options"] == "DENY"
    assert response.headers["X-Request-ID"]


def _endpoint_view(version: int = 1) -> EndpointView:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    return EndpointView(
        id=str(uuid4()),
        url="https://hooks.example.com/relay",
        events=["order.created"],
        status="active",
        circuit_open=False,
        destination_revision=1,
        version=version,
        created_at=now,
        updated_at=now,
    )


def _delivery_view(state: str = "dead_letter") -> DeliveryView:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    return DeliveryView(
        id=str(uuid4()),
        event_id=str(uuid4()),
        endpoint_id=str(uuid4()),
        state=state,  # type: ignore[arg-type]
        generation=1,
        attempt_count=2,
        generation_attempt_count=2,
        next_attempt_at=now,
        last_outcome="retry",
        created_at=now,
        updated_at=now,
        completed_at=now if state in ("delivered", "dead_letter") else None,
        blocker=None,
    )


@pytest.mark.parametrize(
    ("method", "path", "required_scope"),
    [
        ("POST", "/v1/endpoints", "endpoints:write"),
        ("GET", "/v1/endpoints", "endpoints:read"),
        ("GET", f"/v1/endpoints/{uuid4()}", "endpoints:read"),
        ("PATCH", f"/v1/endpoints/{uuid4()}", "endpoints:write"),
        ("POST", f"/v1/endpoints/{uuid4()}/rotate-secret", "endpoints:rotate-secret"),
        ("POST", "/v1/events", "events:write"),
        ("GET", f"/v1/events/{uuid4()}", "events:read"),
        ("GET", "/v1/deliveries", "deliveries:read"),
        ("GET", f"/v1/deliveries/{uuid4()}", "deliveries:read"),
        ("GET", f"/v1/deliveries/{uuid4()}/attempts", "deliveries:read"),
        ("POST", f"/v1/deliveries/{uuid4()}/replay", "deliveries:replay"),
    ],
)
def test_v1_routes_enforce_auth_and_scope(
    method: str, path: str, required_scope: str
) -> None:
    resolver = StubResolver(
        {"wrong-scope-key": TenantContext("tenant-a", "cred-1", frozenset({"none"}))}
    )
    app = create_app(tenant_resolver=resolver)

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            unauth = await client.request(method, path)
            assert unauth.status_code == 401
            assert unauth.headers["WWW-Authenticate"] == "Bearer"
            _assert_security_headers(unauth)

            forbidden = await client.request(
                method, path, headers={"Authorization": "Bearer wrong-scope-key"}
            )
            assert forbidden.status_code == 403, f"expected 403 for {required_scope}"
            assert forbidden.json()["code"] == "FORBIDDEN"
            _assert_security_headers(forbidden)

    asyncio.run(check())


def test_endpoints_lifecycle_headers_and_idempotency() -> None:
    all_scopes = frozenset(
        {"endpoints:write", "endpoints:read", "endpoints:rotate-secret"}
    )
    app = create_app(
        tenant_resolver=StubResolver(
            {"key": TenantContext("tenant-a", "cred-1", all_scopes)}
        )
    )
    endpoint_v1 = _endpoint_view(version=1)
    endpoint_v2 = _endpoint_view(version=2)
    svc = AsyncMock()
    app.state.endpoint_service = svc
    auth = {"Authorization": "Bearer key"}

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            bad_create = await client.post(
                "/v1/endpoints",
                json={"url": "https://hooks.example.com/relay", "events": ["a.b"]},
                headers=auth,
            )
            assert bad_create.status_code == 400
            _assert_security_headers(bad_create)

            svc.create.return_value = (endpoint_v1, "one-time-secret")
            created = await client.post(
                "/v1/endpoints",
                json={
                    "url": "https://hooks.example.com/relay",
                    "events": ["order.created"],
                },
                headers={**auth, "Idempotency-Key": "ep-1"},
            )
            assert created.status_code == 201
            assert created.headers["Location"] == f"/v1/endpoints/{endpoint_v1.id}"
            assert created.headers["ETag"] == '"1"'
            assert created.json()["signing_secret"] == "one-time-secret"
            _assert_security_headers(created)

            svc.create.return_value = (endpoint_v1, None)
            retry = await client.post(
                "/v1/endpoints",
                json={
                    "url": "https://hooks.example.com/relay",
                    "events": ["order.created"],
                },
                headers={**auth, "Idempotency-Key": "ep-1"},
            )
            assert retry.status_code == 200
            assert "signing_secret" not in retry.json()

            svc.list.return_value = EndpointPage(items=[endpoint_v1], next_cursor=None)
            listed = await client.get("/v1/endpoints", headers=auth)
            assert listed.status_code == 200
            assert listed.json()["next_cursor"] is None

            missing_match = await client.patch(
                f"/v1/endpoints/{endpoint_v1.id}",
                json={"status": "paused"},
                headers=auth,
            )
            assert missing_match.status_code == 428
            assert missing_match.json()["code"] == "PRECONDITION_REQUIRED"

            svc.mutate.side_effect = EndpointError(412)
            stale = await client.patch(
                f"/v1/endpoints/{endpoint_v1.id}",
                json={"status": "paused"},
                headers={**auth, "If-Match": '"99"'},
            )
            assert stale.status_code == 412
            assert stale.json()["code"] == "PRECONDITION_FAILED"

            svc.mutate.side_effect = None
            svc.mutate.return_value = EndpointMutationResult(endpoint=endpoint_v2)
            patched = await client.patch(
                f"/v1/endpoints/{endpoint_v1.id}",
                json={"status": "paused"},
                headers={**auth, "If-Match": '"1"'},
            )
            assert patched.status_code == 200
            assert patched.headers["ETag"] == '"2"'

            non_empty = await client.post(
                f"/v1/endpoints/{endpoint_v1.id}/rotate-secret",
                content=b"{}",
                headers={
                    **auth,
                    "If-Match": '"2"',
                    "Content-Type": "application/json",
                },
            )
            assert non_empty.status_code == 400

            svc.mutate.return_value = EndpointMutationResult(
                endpoint=endpoint_v2, signing_secret="rotated-secret"
            )
            rotated = await client.post(
                f"/v1/endpoints/{endpoint_v1.id}/rotate-secret",
                headers={**auth, "If-Match": '"2"'},
            )
            assert rotated.status_code == 200
            assert rotated.json()["signing_secret"] == "rotated-secret"

    asyncio.run(check())


def test_events_ingestion_redacts_payload_and_handles_conflicts() -> None:
    app = create_app(
        tenant_resolver=StubResolver(
            {
                "key": TenantContext(
                    "tenant-a", "cred-1", frozenset({"events:write", "events:read"})
                )
            }
        )
    )
    svc = AsyncMock()
    app.state.event_service = svc
    auth = {"Authorization": "Bearer key"}

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            event_id = str(uuid4())
            svc.accept.return_value = AcceptedEvent(event_id, 2, created=True)
            accepted = await client.post(
                "/v1/events",
                json={"event_type": "order.created", "payload": {"secret_value": "x"}},
                headers={**auth, "Idempotency-Key": "evt-1"},
            )
            assert accepted.status_code == 202
            assert accepted.headers["Location"] == f"/v1/events/{event_id}"
            assert accepted.json() == {"event_id": event_id, "queued_deliveries": 2}

            svc.accept.return_value = AcceptedEvent(event_id, 2, created=False)
            retried = await client.post(
                "/v1/events",
                json={"event_type": "order.created", "payload": {"secret_value": "x"}},
                headers={**auth, "Idempotency-Key": "evt-1"},
            )
            assert retried.status_code == 200

            svc.accept.side_effect = EventConflict()
            conflict = await client.post(
                "/v1/events",
                json={"event_type": "order.created", "payload": {"different": True}},
                headers={**auth, "Idempotency-Key": "evt-1"},
            )
            assert conflict.status_code == 409

            svc.accept.side_effect = BacklogFull()
            full = await client.post(
                "/v1/events",
                json={"event_type": "order.created", "payload": {}},
                headers={**auth, "Idempotency-Key": "evt-2"},
            )
            assert full.status_code == 429
            assert "Retry-After" in full.headers

            dup = await client.post(
                "/v1/events",
                content=b'{"event_type":"a.b","payload":{"x":1,"x":2}}',
                headers={
                    **auth,
                    "Idempotency-Key": "evt-3",
                    "Content-Type": "application/json",
                },
            )
            assert dup.status_code == 400

            svc.find.return_value = EventMetadata(
                event_id=event_id,
                event_type="order.created",
                queued_deliveries=2,
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
            meta = await client.get(f"/v1/events/{event_id}", headers=auth)
            assert meta.status_code == 200
            assert "payload" not in meta.json()
            assert meta.json()["queued_deliveries"] == 2

    asyncio.run(check())


def test_deliveries_and_replay_contracts() -> None:
    app = create_app(
        tenant_resolver=StubResolver(
            {
                "key": TenantContext(
                    "tenant-a",
                    "cred-1",
                    frozenset({"deliveries:read", "deliveries:replay"}),
                )
            }
        )
    )
    svc = AsyncMock()
    app.state.delivery_service = svc
    auth = {"Authorization": "Bearer key"}
    delivery = _delivery_view()

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            svc.list_deliveries.return_value = DeliveryPage(
                items=[delivery], next_cursor=None
            )
            listed = await client.get("/v1/deliveries", headers=auth)
            assert listed.status_code == 200
            assert listed.json()["items"][0]["id"] == delivery.id

            svc.attempts.return_value = DeliveryAttemptPage(
                items=[
                    DeliveryAttemptView(
                        attempt_number=1,
                        generation=1,
                        outcome="retry",
                        http_status=503,
                        latency_ms=42,
                        created_at=datetime(2026, 1, 1, tzinfo=UTC),
                    )
                ],
                next_cursor=None,
            )
            attempts = await client.get(
                f"/v1/deliveries/{delivery.id}/attempts", headers=auth
            )
            assert attempts.status_code == 200
            assert "response_snippet" not in attempts.json()["items"][0]

            bad_replay = await client.post(
                f"/v1/deliveries/{delivery.id}/replay",
                content=b"{}",
                headers={
                    **auth,
                    "Idempotency-Key": "rep-1",
                    "Content-Type": "application/json",
                },
            )
            assert bad_replay.status_code == 400

            svc.replay.return_value = ReplayResult(
                delivery_id=delivery.id, generation=2, created=True
            )
            replayed = await client.post(
                f"/v1/deliveries/{delivery.id}/replay",
                headers={**auth, "Idempotency-Key": "rep-1"},
            )
            assert replayed.status_code == 202
            assert replayed.headers["Location"] == f"/v1/deliveries/{delivery.id}"
            assert replayed.json() == {"delivery_id": delivery.id, "generation": 2}

            svc.replay.return_value = ReplayResult(
                delivery_id=delivery.id, generation=2, created=False
            )
            replay_retry = await client.post(
                f"/v1/deliveries/{delivery.id}/replay",
                headers={**auth, "Idempotency-Key": "rep-1"},
            )
            assert replay_retry.status_code == 200

            svc.replay.side_effect = DeliveryError(409)
            ineligible = await client.post(
                f"/v1/deliveries/{delivery.id}/replay",
                headers={**auth, "Idempotency-Key": "rep-2"},
            )
            assert ineligible.status_code == 409

    asyncio.run(check())


def test_docs_disabled_when_configured_off() -> None:
    app = create_app(docs_enabled=False)

    async def check() -> None:
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as client,
        ):
            for path in ("/docs", "/redoc", "/openapi.json"):
                assert (await client.get(path)).status_code == 404

    asyncio.run(check())
