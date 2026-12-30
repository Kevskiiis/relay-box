"""Pure psycopg plain-SQL migration runner with advisory locking and checksums."""

import hashlib
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from relay_box.config.settings import MigrationSettings

ADVISORY_LOCK_KEY = 1587632163
DEFAULT_SQL_DIR = Path(__file__).resolve().parent / "sql"

_VERSION_PATTERN = re.compile(r"^[0-9]{4}_[a-z0-9_]+$", re.ASCII)
_UP_MARKER = "-- migrate:up"
_DOWN_MARKER = "-- migrate:down"


class MigrationError(RuntimeError):
    """Base error for migration loading, validation, or execution failures."""


class MigrationChecksumError(MigrationError):
    """An already-applied migration file was modified on disk."""


@dataclass(frozen=True, slots=True)
class SqlMigration:
    version: str
    up_sql: str
    down_sql: str
    checksum: str


@dataclass(frozen=True, slots=True)
class MigrationStatus:
    applied: list[str]
    pending: list[str]


def _parse_migration_file(path: Path) -> SqlMigration:
    version = path.stem
    if not _VERSION_PATTERN.fullmatch(version):
        raise MigrationError(f"invalid migration filename: {path.name}")
    content = path.read_text(encoding="utf-8")
    up_count = content.count(_UP_MARKER)
    down_count = content.count(_DOWN_MARKER)
    if up_count != 1 or down_count != 1:
        raise MigrationError(
            f"migration {path.name} must contain exactly one up and one down marker"
        )
    up_index = content.index(_UP_MARKER)
    down_index = content.index(_DOWN_MARKER)
    if up_index > down_index:
        raise MigrationError(
            f"migration {path.name} must place {_UP_MARKER} before {_DOWN_MARKER}"
        )
    up_sql = content[up_index + len(_UP_MARKER) : down_index].strip()
    down_sql = content[down_index + len(_DOWN_MARKER) :].strip()
    if not up_sql or not down_sql:
        raise MigrationError(f"migration {path.name} has empty up or down SQL")
    checksum = hashlib.sha256(up_sql.encode("utf-8")).hexdigest()
    return SqlMigration(
        version=version, up_sql=up_sql, down_sql=down_sql, checksum=checksum
    )


def load_migrations(sql_dir: Path = DEFAULT_SQL_DIR) -> list[SqlMigration]:
    """Load and validate ordered .sql migrations from sql_dir."""
    if not sql_dir.is_dir():
        raise MigrationError(f"migration directory not found: {sql_dir}")
    paths = sorted(sql_dir.glob("*.sql"))
    migrations: list[SqlMigration] = []
    seen_versions: set[str] = set()
    for path in paths:
        migration = _parse_migration_file(path)
        if migration.version in seen_versions:
            raise MigrationError(f"duplicate migration version: {migration.version}")
        seen_versions.add(migration.version)
        migrations.append(migration)
    return migrations


def resolve_migration_dsn(settings: MigrationSettings) -> str:
    """Resolve the schema-owner migration DSN, disallowing fallback in production."""
    dsn = settings.database.migration_dsn
    if dsn is None and settings.app.env != "production":
        dsn = settings.database.dsn
    if dsn is None:
        raise MigrationError(
            "set RELAY_BOX_DATABASE__MIGRATION_DSN before running migrations"
        )
    return str(dsn.get_secret_value())


def _ensure_state_table(connection: Any) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version text PRIMARY KEY,
            checksum text NOT NULL CHECK (length(checksum) = 64),
            applied_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )


def _fetch_applied(connection: Any) -> dict[str, str]:
    cursor = connection.execute(
        "SELECT version, checksum FROM schema_migrations ORDER BY version"
    )
    return {str(row[0]): str(row[1]) for row in cursor.fetchall()}


def _verify_checksums(migrations: list[SqlMigration], applied: dict[str, str]) -> None:
    by_version = {migration.version: migration for migration in migrations}
    for version, recorded_checksum in applied.items():
        migration = by_version.get(version)
        if migration is None:
            raise MigrationError(f"applied migration missing from disk: {version}")
        if migration.checksum != recorded_checksum:
            raise MigrationChecksumError(
                f"checksum mismatch for applied migration {version}"
            )


@contextmanager
def _locked_session(connection: Any) -> Iterator[None]:
    """Serialize concurrent migration runners using a PostgreSQL advisory lock."""
    connection.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
    connection.commit()
    try:
        with connection.transaction():
            _ensure_state_table(connection)
        yield
    finally:
        connection.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
        connection.commit()


def open_migration_connection(settings: MigrationSettings) -> psycopg.Connection[Any]:
    dsn = resolve_migration_dsn(settings)
    return psycopg.connect(
        dsn,
        connect_timeout=settings.database.connect_timeout_seconds,
        options="-c lock_timeout=5000 -c statement_timeout=60000",
    )


def upgrade(
    connection: Any,
    migrations: list[SqlMigration] | None = None,
    *,
    target: str | None = None,
) -> list[str]:
    """Apply pending migrations in order inside individual transactions."""
    all_migrations = load_migrations() if migrations is None else migrations
    if target is not None and target not in {m.version for m in all_migrations}:
        raise MigrationError(f"unknown target migration: {target}")
    applied_now: list[str] = []
    with _locked_session(connection):
        applied = _fetch_applied(connection)
        _verify_checksums(all_migrations, applied)
        for migration in all_migrations:
            if migration.version in applied:
                if migration.version == target:
                    break
                continue
            with connection.transaction():
                connection.execute(migration.up_sql)
                connection.execute(
                    "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                    (migration.version, migration.checksum),
                )
            applied_now.append(migration.version)
            if migration.version == target:
                break
    return applied_now


def downgrade(
    connection: Any,
    migrations: list[SqlMigration] | None = None,
    *,
    steps: int = 1,
    target: str | None = None,
) -> list[str]:
    """Roll back applied migrations in reverse order inside individual transactions."""
    if steps < 1:
        raise MigrationError("downgrade steps must be at least 1")
    all_migrations = load_migrations() if migrations is None else migrations
    by_version = {migration.version: migration for migration in all_migrations}
    if target is not None and target not in by_version:
        raise MigrationError(f"unknown target migration: {target}")
    rolled_back: list[str] = []
    with _locked_session(connection):
        applied = _fetch_applied(connection)
        _verify_checksums(all_migrations, applied)
        ordered_applied = [
            migration.version
            for migration in reversed(all_migrations)
            if migration.version in applied
        ]
        for version in ordered_applied:
            if target is not None and version == target:
                break
            if target is None and len(rolled_back) >= steps:
                break
            migration = by_version[version]
            with connection.transaction():
                connection.execute(migration.down_sql)
                connection.execute(
                    "DELETE FROM schema_migrations WHERE version = %s",
                    (version,),
                )
            rolled_back.append(version)
    return rolled_back


def status(
    connection: Any, migrations: list[SqlMigration] | None = None
) -> MigrationStatus:
    """Verify applied checksums and report applied vs. pending migration versions."""
    all_migrations = load_migrations() if migrations is None else migrations
    with _locked_session(connection):
        applied = _fetch_applied(connection)
        _verify_checksums(all_migrations, applied)
    applied_list = [m.version for m in all_migrations if m.version in applied]
    pending_list = [m.version for m in all_migrations if m.version not in applied]
    return MigrationStatus(applied=applied_list, pending=pending_list)
