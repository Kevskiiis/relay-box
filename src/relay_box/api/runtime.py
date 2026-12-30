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
    rate_limit_redis: Cluster | None = None
    stopping: bool = False

    @property
    def limiter_redis(self) -> Cluster | None:
        """Return dedicated rate-limit Redis cluster when configured, else primary."""
        return (
            self.rate_limit_redis if self.rate_limit_redis is not None else self.redis
        )

    @property
    def enforce_limits(self) -> bool:
        settings = self.settings
        return settings.rate_limit.enabled and (
            settings.app.env == "production"
            or self.limiter_redis is not None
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
        limiter_redis = (
            Cluster(settings.rate_limit_redis)
            if settings.rate_limit_redis is not None
            and settings.rate_limit_redis.cluster_nodes
            else None
        )
        if limiter_redis:
            resources.push_async_callback(limiter_redis.close)
        runtime = Runtime(settings, telemetry, database, redis, limiter_redis)
        try:
            yield runtime
        finally:
            runtime.stopping = True
