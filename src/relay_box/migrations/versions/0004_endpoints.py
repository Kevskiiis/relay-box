"""Endpoint configuration and one-time registration idempotency."""

from alembic import op

revision = "0004_endpoints"
down_revision = "0003_tenants_credentials"


def upgrade() -> None:
    op.execute("""CREATE TABLE endpoints (
        id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES tenants(id),
        url text NOT NULL, events text[] NOT NULL,
        status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused')),
        circuit_open boolean NOT NULL DEFAULT false, failure_count integer NOT NULL DEFAULT 0,
        destination_revision bigint NOT NULL DEFAULT 1, version bigint NOT NULL DEFAULT 1,
        secret_key_id text NOT NULL, secret_nonce bytea NOT NULL, secret_ciphertext bytea NOT NULL,
        previous_key_id text, previous_nonce bytea, previous_ciphertext bytea, previous_expires_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
        UNIQUE (tenant_id, id), CHECK (cardinality(events) BETWEEN 1 AND 100)
    )""")
    op.execute(
        "CREATE INDEX endpoints_tenant_page_idx ON endpoints (tenant_id, created_at, id)"
    )
    op.execute("CREATE INDEX endpoints_events_idx ON endpoints USING gin (events)")
    op.execute("""CREATE TABLE endpoint_create_keys (
        tenant_id uuid NOT NULL, operation_key text NOT NULL, fingerprint bytea NOT NULL,
        endpoint_id uuid NOT NULL, PRIMARY KEY (tenant_id, operation_key),
        FOREIGN KEY (tenant_id, endpoint_id) REFERENCES endpoints (tenant_id, id)
    )""")
    op.execute("""CREATE TABLE endpoint_audit (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tenant_id uuid NOT NULL,
        endpoint_id uuid NOT NULL, credential_id uuid NOT NULL, action text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        FOREIGN KEY (tenant_id, endpoint_id) REFERENCES endpoints (tenant_id, id)
    )""")


def downgrade() -> None:
    op.drop_table("endpoint_audit")
    op.drop_table("endpoint_create_keys")
    op.drop_table("endpoints")
