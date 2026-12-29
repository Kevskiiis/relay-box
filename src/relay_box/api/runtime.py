"""Resource ownership for the HTTP process."""

from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass

from starlette.requests import Request

from relay_box.config.settings import Settings
from relay_box.infrastructure.database import Database
from relay_box.infrastructure.redis import Cluster
from relay_box.observability.telemetry import Telemetry


@dataclass(slots=True)
class Runtime:
    settings: Settings
    telemetry: Telemetry
    database: Database | None
    redis: Cluster | None
    stopping: bool = False

    @property
    def enforce_limits(self) -> bool:
        settings = self.settings
        return settings.rate_limit.enabled and (
            settings.app.env == "production"
            or self.redis is not None
            or "enabled" in settings.rate_limit.model_fields_set
        )


def request_runtime(request: Request) -> Runtime:
    runtime: Runtime = request.app.state.runtime
    return runtime


@asynccontextmanager
async def api_runtime(settings: Settings) -> AsyncIterator[Runtime]:
    async with AsyncExitStack() as resources:
        endpoint = settings.observability.otlp_endpoint
        telemetry = Telemetry("api", str(endpoint) if endpoint else None)
        resources.push_async_callback(telemetry.aclose)
        database = (
            Database(settings.database, telemetry) if settings.database.dsn else None
        )
        if database:
            resources.push_async_callback(database.close)
            await database.open(wait=False)
        redis = Cluster(settings.redis) if settings.redis.cluster_nodes else None
        if redis:
            resources.push_async_callback(redis.close)
        runtime = Runtime(settings, telemetry, database, redis)
        try:
            yield runtime
        finally:
            runtime.stopping = True
