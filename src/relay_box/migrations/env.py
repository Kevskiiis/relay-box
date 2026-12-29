"""Use independent migration credentials supplied by centralized settings."""

from alembic import context
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from relay_box.config.settings import MigrationSettings

settings = MigrationSettings()
dsn = settings.database.migration_dsn
if dsn is None and settings.app.env != "production":
    dsn = settings.database.dsn
if dsn is None:
    raise RuntimeError(
        "set RELAY_BOX_DATABASE__MIGRATION_DSN before running migrations"
    )
url = make_url(str(dsn.get_secret_value())).set(drivername="postgresql+psycopg")

if context.is_offline_mode():
    context.configure(dialect_name="postgresql", literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()
else:
    engine = create_engine(
        url,
        poolclass=NullPool,
        connect_args={
            "connect_timeout": settings.database.connect_timeout_seconds,
            "options": "-c lock_timeout=5000 -c statement_timeout=60000",
        },
    )
    try:
        with engine.connect() as connection:
            # A rollout may retry a migration job; serialize schema changes.
            connection.exec_driver_sql("SELECT pg_advisory_lock(1587632163)")
            connection.commit()
            context.configure(connection=connection, transaction_per_migration=True)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()
