"""Record tenant operator mutations without credential material."""

from alembic import op

revision = "0005_tenant_operator_audit"
down_revision = "0005_delivery"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE tenant_operator_audit (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL REFERENCES tenants(id),
            credential_id uuid REFERENCES tenant_credentials(id),
            operator_id text NOT NULL CHECK (length(operator_id) BETWEEN 1 AND 200),
            action text NOT NULL CHECK (action IN ('tenant.create', 'credential.issue', 'credential.revoke')),
            created_at timestamptz NOT NULL DEFAULT now()
        )
    """)


def downgrade() -> None:
    op.drop_table("tenant_operator_audit")
