"""Unit tests for the pure psycopg SQL migration runner."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from pydantic import PostgresDsn, Secret

from relay_box.apps.migrate import parser
from relay_box.config.settings import AppSettings, DatabaseSettings, MigrationSettings
from relay_box.migrations.runner import (
    ADVISORY_LOCK_KEY,
    MigrationChecksumError,
    MigrationError,
    SqlMigration,
    downgrade,
    load_migrations,
    resolve_migration_dsn,
    status,
    upgrade,
)


class FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._rows = rows or []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class FakeConnection:
    def __init__(self) -> None:
        self.applied: dict[str, str] = {}
        self.executed: list[str] = []
        self.locks: list[tuple[str, int]] = []
        self.commits = 0

    @contextmanager
    def transaction(self) -> Iterator[None]:
        yield

    def commit(self) -> None:
        self.commits += 1

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        normalized = " ".join(sql.split())
        if "pg_advisory_lock" in normalized:
            assert params is not None
            self.locks.append(("lock", int(params[0])))
            return FakeCursor()
        if "pg_advisory_unlock" in normalized:
            assert params is not None
            self.locks.append(("unlock", int(params[0])))
            return FakeCursor()
        if normalized.startswith("CREATE TABLE IF NOT EXISTS schema_migrations"):
            return FakeCursor()
        if normalized.startswith("SELECT version, checksum FROM schema_migrations"):
            return FakeCursor(sorted(self.applied.items()))
        if normalized.startswith("INSERT INTO schema_migrations"):
            assert params is not None
            self.applied[str(params[0])] = str(params[1])
            return FakeCursor()
        if normalized.startswith("DELETE FROM schema_migrations"):
            assert params is not None
            self.applied.pop(str(params[0]), None)
            return FakeCursor()
        self.executed.append(normalized)
        return FakeCursor()


def test_real_sql_migrations_load_cleanly_in_sequence() -> None:
    migrations = load_migrations()
    versions = [m.version for m in migrations]
    assert versions == [
        "0001_work_intent",
        "0002_work_indexes",
        "0003_tenants_credentials",
        "0004_endpoints",
        "0005_delivery",
        "0006_tenant_operator_audit",
        "0007_sprint1_hardening",
        "0008_drop_legacy_work",
    ]
    assert all(m.up_sql and m.down_sql and len(m.checksum) == 64 for m in migrations)


def test_loader_rejects_bad_names_and_missing_markers(tmp_path: Path) -> None:
    (tmp_path / "bad_name.sql").write_text(
        "-- migrate:up\nSELECT 1;\n-- migrate:down\nSELECT 1;"
    )
    with pytest.raises(MigrationError, match="invalid migration filename"):
        load_migrations(tmp_path)

    (tmp_path / "bad_name.sql").unlink()
    (tmp_path / "0001_missing_down.sql").write_text("-- migrate:up\nSELECT 1;")
    with pytest.raises(MigrationError, match="exactly one up and one down"):
        load_migrations(tmp_path)


def test_upgrade_downgrade_status_and_advisory_lock() -> None:
    migrations = [
        SqlMigration("0001_a", "CREATE TABLE a (id int);", "DROP TABLE a;", "a" * 64),
        SqlMigration("0002_b", "CREATE TABLE b (id int);", "DROP TABLE b;", "b" * 64),
        SqlMigration("0003_c", "CREATE TABLE c (id int);", "DROP TABLE c;", "c" * 64),
    ]
    conn = FakeConnection()

    assert upgrade(conn, migrations, target="0002_b") == ["0001_a", "0002_b"]
    assert conn.locks == [("lock", ADVISORY_LOCK_KEY), ("unlock", ADVISORY_LOCK_KEY)]
    assert status(conn, migrations).applied == ["0001_a", "0002_b"]
    assert status(conn, migrations).pending == ["0003_c"]

    # Idempotent upgrade applies only remaining migration
    assert upgrade(conn, migrations) == ["0003_c"]
    assert upgrade(conn, migrations) == []

    # Roll back 1 step
    assert downgrade(conn, migrations, steps=1) == ["0003_c"]
    assert status(conn, migrations).applied == ["0001_a", "0002_b"]

    # Roll back down to target
    assert downgrade(conn, migrations, target="0001_a") == ["0002_b"]
    assert status(conn, migrations).applied == ["0001_a"]


def test_checksum_mismatch_aborts_before_applying() -> None:
    migrations = [
        SqlMigration("0001_a", "CREATE TABLE a (id int);", "DROP TABLE a;", "a" * 64),
        SqlMigration("0002_b", "CREATE TABLE b (id int);", "DROP TABLE b;", "b" * 64),
    ]
    conn = FakeConnection()
    conn.applied["0001_a"] = "f" * 64
    with pytest.raises(MigrationChecksumError):
        upgrade(conn, migrations)
    assert not conn.executed


def test_production_requires_dedicated_migration_dsn() -> None:
    runtime_dsn: Secret[PostgresDsn] = Secret(
        PostgresDsn("postgresql://app:pw@db/relay")
    )
    prod = MigrationSettings(
        app=AppSettings(env="production"),
        database=DatabaseSettings(dsn=runtime_dsn),
    )
    with pytest.raises(MigrationError, match="MIGRATION_DSN"):
        resolve_migration_dsn(prod)

    dev = MigrationSettings(
        app=AppSettings(env="development"),
        database=DatabaseSettings(dsn=runtime_dsn),
    )
    assert resolve_migration_dsn(dev) == "postgresql://app:pw@db/relay"


def test_cli_parser_commands() -> None:
    assert parser().parse_args(
        ["upgrade", "--target", "0003_tenants_credentials"]
    ).target == ("0003_tenants_credentials")
    assert parser().parse_args(["downgrade", "--steps", "2"]).steps == 2
    assert parser().parse_args(["status"]).command == "status"
