import asyncio
import json

import httpx
import structlog
from pytest import CaptureFixture

from relay_box.apps.api import create_app, lifespan
from relay_box.config.version import APP_VERSION
from relay_box.core.error_codes import ErrorCode
from relay_box.core.exceptions import AppError


def test_errors_are_flat_correlated_and_do_not_leak_request_data(
    capsys: CaptureFixture[str],
) -> None:
    app = create_app()

    @app.get("/validates")
    async def validates(count: int) -> int:
        return count

    @app.get("/conflict")
    async def conflict() -> None:
        raise AppError(ErrorCode.CONFLICT, "Already exists.", 409)

    @app.get("/broken")
    async def broken() -> None:
        structlog.get_logger().info(
            "example", headers={"Authorization": "Bearer hidden"}
        )
        raise RuntimeError("do not expose this exception")

    async def exercise_requests() -> None:
        transport = httpx.ASGITransport(app=app)
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=transport, base_url="http://localhost"
            ) as client,
        ):
            assert (await client.get("/health")).json() == {"status": "ok"}
            assert (await client.get("/healthz")).json()["version"] == APP_VERSION
            for path, status, code in (
                ("/missing", 404, "NOT_FOUND"),
                ("/validates?count=private-value", 422, "VALIDATION_ERROR"),
                ("/conflict", 409, "CONFLICT"),
                ("/broken", 500, "INTERNAL_ERROR"),
            ):
                response = await client.get(
                    path, headers={"X-Request-ID": "request-123"}
                )
                body = response.json()
                assert response.status_code == status
                assert set(body) == {"code", "message", "request_id", "details"}
                assert body["code"] == code
                assert (
                    body["request_id"]
                    == response.headers["X-Request-ID"]
                    == "request-123"
                )
                assert response.headers["Cache-Control"] == "no-store"
                assert "private-value" not in response.text
                assert "do not expose" not in response.text

    asyncio.run(exercise_requests())

    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    by_event = {event["event"]: event for event in logs}
    assert by_event["example"]["headers"]["Authorization"] == "[REDACTED]"
    assert by_event["unhandled_request_error"]["correlation_id"] == "request-123"
    assert by_event["unhandled_request_error"]["traceback"]
    assert "do not expose" not in str(logs)
