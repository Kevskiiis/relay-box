"""Verify public API version and liveness from a source or installed import."""

import asyncio
from importlib.metadata import version

import httpx

from relay_box.apps.api import create_app, lifespan


async def smoke() -> None:
    app = create_app()
    async with (
        lifespan(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://localhost"
        ) as client,
    ):
        expected = version("relay-box")
        response = await client.get("/healthz")
        assert response.status_code == 200
        assert (
            response.json()["version"] == app.openapi()["info"]["version"] == expected
        )


if __name__ == "__main__":
    asyncio.run(smoke())
