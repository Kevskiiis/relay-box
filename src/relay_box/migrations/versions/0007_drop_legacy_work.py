"""Drop the removed legacy synthetic relay_work table."""

from alembic import op

revision = "0007_drop_legacy_work"
down_revision = "0006_sprint1_hardening"


def upgrade() -> None:
    op.drop_table("relay_work")


def downgrade() -> None:
    op.execute("""
        CREATE TABLE relay_work (
            id uuid PRIMARY KEY,
            kind text NOT NULL,
            scope text NOT NULL,
            schema_version smallint NOT NULL CHECK (schema_version > 0),
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            available_at timestamptz NOT NULL,
            published_at timestamptz,
            lease_token uuid,
            lease_until timestamptz,
            finished_at timestamptz,
            attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
            outcome text CHECK (outcome IN ('succeeded', 'failed')),
            CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
            CHECK ((finished_at IS NULL) = (outcome IS NULL)),
            CHECK (finished_at IS NULL OR lease_token IS NULL)
        )
    """)
    op.execute("""
        CREATE INDEX relay_work_due ON relay_work (kind, available_at, id)
        WHERE finished_at IS NULL
    """)
    op.execute("""
        CREATE INDEX relay_work_active_scope ON relay_work (scope, lease_until)
        WHERE finished_at IS NULL AND lease_token IS NOT NULL
    """)
