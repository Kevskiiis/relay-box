"""Add tenant identity and scoped credentials without changing legacy work."""

from alembic import op

revision = "0003_tenants_credentials"
down_revision = "0002_work_indexes"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE tenants (
            id uuid PRIMARY KEY,
            name text NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
            active boolean NOT NULL DEFAULT true,
            created_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE TABLE tenant_credentials (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL REFERENCES tenants(id),
            key_digest bytea NOT NULL UNIQUE CHECK (octet_length(key_digest) = 32),
            scopes text[] NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            expires_at timestamptz,
            revoked_at timestamptz,
            CHECK (expires_at IS NULL OR expires_at > created_at)
        )
    """)
    op.execute("""
        CREATE INDEX tenant_credentials_tenant_idx
        ON tenant_credentials (tenant_id, id)
    """)


def downgrade() -> None:
    op.drop_table("tenant_credentials")
    op.drop_table("tenants")
