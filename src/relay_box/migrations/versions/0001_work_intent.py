"""Create durable foundation job intents."""

from alembic import op

revision = "0001_work_intent"
down_revision = None


def upgrade() -> None:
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


def downgrade() -> None:
    op.drop_table("relay_work")
