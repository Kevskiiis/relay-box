"""Durable events, deliveries, attempts, and transactional dispatch intent."""

from alembic import op

revision = "0005_delivery"
down_revision = "0004_endpoints"


def upgrade() -> None:
    op.execute("""CREATE TABLE events (
        id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES tenants(id),
        event_type text NOT NULL, payload jsonb NOT NULL,
        idempotency_key text NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 128),
        fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
        queued_deliveries integer NOT NULL DEFAULT 0 CHECK (queued_deliveries >= 0),
        created_at timestamptz NOT NULL DEFAULT now(),
        UNIQUE (tenant_id, id), UNIQUE (tenant_id, idempotency_key)
    )""")
    op.execute("""CREATE TABLE deliveries (
        id uuid PRIMARY KEY, tenant_id uuid NOT NULL, event_id uuid NOT NULL, endpoint_id uuid NOT NULL,
        destination_url text NOT NULL, destination_revision bigint NOT NULL,
        state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','retrying','delivered','dead_letter')),
        generation integer NOT NULL DEFAULT 1 CHECK (generation > 0),
        attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
        generation_attempt_count integer NOT NULL DEFAULT 0 CHECK (generation_attempt_count >= 0),
        next_attempt_at timestamptz NOT NULL DEFAULT now(), claim_token uuid, claim_expires_at timestamptz,
        last_outcome text, created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz,
        UNIQUE (tenant_id, id), UNIQUE (event_id, endpoint_id),
        FOREIGN KEY (tenant_id, event_id) REFERENCES events (tenant_id, id),
        FOREIGN KEY (tenant_id, endpoint_id) REFERENCES endpoints (tenant_id, id),
        CHECK ((claim_token IS NULL) = (claim_expires_at IS NULL))
    )""")
    op.execute(
        "CREATE INDEX deliveries_tenant_page_idx ON deliveries (tenant_id, created_at, id)"
    )
    op.execute(
        "CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at, id) WHERE state IN ('pending','retrying')"
    )
    op.execute("""CREATE TABLE delivery_attempts (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, tenant_id uuid NOT NULL,
        delivery_id uuid NOT NULL, attempt_number integer NOT NULL CHECK (attempt_number > 0),
        generation integer NOT NULL CHECK (generation > 0), outcome text NOT NULL,
        http_status integer, latency_ms integer CHECK (latency_ms >= 0),
        created_at timestamptz NOT NULL DEFAULT now(),
        UNIQUE (delivery_id, attempt_number),
        FOREIGN KEY (tenant_id, delivery_id) REFERENCES deliveries (tenant_id, id)
    )""")
    op.execute(
        "CREATE INDEX delivery_attempts_tenant_idx ON delivery_attempts (tenant_id, delivery_id, attempt_number)"
    )
    op.execute("""CREATE TABLE delivery_outbox (
        id uuid PRIMARY KEY, tenant_id uuid NOT NULL, delivery_id uuid NOT NULL,
        generation integer NOT NULL CHECK (generation > 0), available_at timestamptz NOT NULL DEFAULT now(),
        claim_token uuid, claim_expires_at timestamptz, published_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT now(), UNIQUE (delivery_id, generation),
        FOREIGN KEY (tenant_id, delivery_id) REFERENCES deliveries (tenant_id, id),
        CHECK ((claim_token IS NULL) = (claim_expires_at IS NULL))
    )""")
    op.execute(
        "CREATE INDEX delivery_outbox_due_idx ON delivery_outbox (available_at, id) WHERE published_at IS NULL"
    )


def downgrade() -> None:
    op.drop_table("delivery_outbox")
    op.drop_table("delivery_attempts")
    op.drop_table("deliveries")
    op.drop_table("events")
