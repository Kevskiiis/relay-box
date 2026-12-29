"""Explicit ownership of PostgreSQL connections and transactions."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from time import monotonic
from typing import Any

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from relay_box.config.settings import DatabaseSettings
from relay_box.observability.telemetry import Telemetry

Row = tuple[Any, ...]


class Database:
    def __init__(
        self, config: DatabaseSettings, telemetry: Telemetry | None = None
    ) -> None:
        if config.dsn is None:
            raise ValueError("a PostgreSQL DSN is required")
        self.timeout = config.acquire_timeout_seconds
        self.telemetry = telemetry
        options = (
            f"-c statement_timeout={max(1, int(config.statement_timeout_seconds * 1000))} "
            f"-c lock_timeout={max(1, int(config.lock_timeout_seconds * 1000))} "
            "-c idle_in_transaction_session_timeout=10000"
        )
        self.pool: AsyncConnectionPool[AsyncConnection[Row]] = AsyncConnectionPool(
            str(config.dsn.get_secret_value()),
            kwargs={
                "connect_timeout": config.connect_timeout_seconds,
                "options": options,
            },
            min_size=config.pool_min_size,
            max_size=config.pool_max_size,
            max_waiting=config.pool_max_size * 2,
            timeout=self.timeout,
            open=False,
        )

    async def open(self, *, wait: bool = True) -> None:
        await self.pool.open(wait=wait, timeout=self.timeout)

    async def close(self) -> None:
        await self.pool.close(timeout=self.timeout)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncConnection[Row]]:
        started = monotonic()
        async with self.pool.connection(timeout=self.timeout) as connection:
            if self.telemetry is not None:
                self.telemetry.pool_wait.observe(monotonic() - started)
            async with connection.transaction():
                yield connection

    async def ping(self) -> None:
        async with self.transaction() as connection:
            await connection.execute("SELECT 1")
