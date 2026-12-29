"""Bound pending-work and active-scope scans."""

from alembic import op

revision = "0002_work_indexes"
down_revision = "0001_work_intent"


def upgrade() -> None:
    op.execute("""
        CREATE INDEX relay_work_due ON relay_work (kind, available_at, id)
        WHERE finished_at IS NULL
    """)
    op.execute("""
        CREATE INDEX relay_work_active_scope ON relay_work (scope, lease_until)
        WHERE finished_at IS NULL AND lease_token IS NOT NULL
    """)


def downgrade() -> None:
    op.drop_index("relay_work_active_scope")
    op.drop_index("relay_work_due")
