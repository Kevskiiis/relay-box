"""Service integration tests verifying Alembic schema state against PostgreSQL."""

import asyncio
import os

import pytest

from relay_box.config.settings import Settings
from relay_box.infrastructure.database import Database

pytestmark = [
    pytest.mark.services,
    pytest.mark.skipif(
        os.getenv("RELAY_BOX_TEST_SERVICES") != "1", reason="requires isolated services"
    ),
]


def test_sprint1_schema_present_and_legacy_work_dropped() -> None:
    async def check() -> None:
        db = Database(Settings().database)
        await db.open()
        try:
            async with db.transaction() as connection:
                cursor = await connection.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                    """
                )
                tables = {str(row[0]) for row in await cursor.fetchall()}
                expected = {
                    "tenants",
                    "tenant_credentials",
                    "tenant_operator_audit",
                    "endpoints",
                    "endpoint_create_keys",
                    "endpoint_audit",
                    "events",
                    "deliveries",
                    "delivery_attempts",
                    "delivery_outbox",
                    "delivery_replay_keys",
                    "delivery_audit",
                }
                assert expected <= tables
                assert "relay_work" not in tables
        finally:
            await db.close()

    asyncio.run(check())
