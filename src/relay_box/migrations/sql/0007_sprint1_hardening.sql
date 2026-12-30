-- migrate:up
ALTER TABLE tenant_credentials
ADD CONSTRAINT tenant_credentials_tenant_id_id_key UNIQUE (tenant_id, id);

ALTER TABLE endpoints
ADD COLUMN circuit_opened_at timestamptz,
ADD CONSTRAINT endpoints_previous_secret_complete_chk CHECK (
    (
        previous_key_id IS NULL
        AND previous_nonce IS NULL
        AND previous_ciphertext IS NULL
        AND previous_expires_at IS NULL
    )
    OR (
        previous_key_id IS NOT NULL
        AND previous_nonce IS NOT NULL
        AND previous_ciphertext IS NOT NULL
        AND previous_expires_at IS NOT NULL
    )
);

CREATE INDEX endpoints_tenant_status_page_idx
ON endpoints (tenant_id, status, created_at, id);

CREATE INDEX endpoints_previous_secret_expiry_idx
ON endpoints (previous_expires_at, id)
WHERE previous_expires_at IS NOT NULL;

ALTER TABLE endpoint_audit
ADD CONSTRAINT endpoint_audit_tenant_credential_fk
FOREIGN KEY (tenant_id, credential_id)
REFERENCES tenant_credentials (tenant_id, id);

CREATE INDEX events_tenant_page_idx
ON events (tenant_id, created_at, id);

CREATE INDEX deliveries_tenant_state_page_idx
ON deliveries (tenant_id, state, created_at, id);

CREATE INDEX deliveries_tenant_event_page_idx
ON deliveries (tenant_id, event_id, created_at, id);

CREATE INDEX deliveries_tenant_endpoint_page_idx
ON deliveries (tenant_id, endpoint_id, created_at, id);

CREATE INDEX deliveries_tenant_backlog_idx
ON deliveries (tenant_id, id)
WHERE state IN ('pending', 'retrying');

CREATE INDEX deliveries_endpoint_unsent_rev_idx
ON deliveries (tenant_id, endpoint_id, destination_revision, id)
WHERE state IN ('pending', 'retrying');

ALTER TABLE delivery_attempts
ADD COLUMN response_snippet bytea
CHECK (response_snippet IS NULL OR octet_length(response_snippet) <= 2048);

ALTER TABLE delivery_outbox
ADD COLUMN publish_attempts integer NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
ADD COLUMN last_error text,
ADD COLUMN last_reconciled_at timestamptz,
ADD COLUMN reconcile_count integer NOT NULL DEFAULT 0 CHECK (reconcile_count >= 0),
ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();

CREATE INDEX delivery_outbox_reconcile_idx
ON delivery_outbox (published_at, id)
WHERE published_at IS NOT NULL;

CREATE INDEX delivery_outbox_claim_expiry_idx
ON delivery_outbox (claim_expires_at, id)
WHERE published_at IS NULL AND claim_expires_at IS NOT NULL;

CREATE TABLE delivery_replay_keys (
    tenant_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    operation_key text NOT NULL CHECK (length(operation_key) BETWEEN 1 AND 128),
    generation integer NOT NULL CHECK (generation > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, delivery_id, operation_key),
    FOREIGN KEY (tenant_id, delivery_id) REFERENCES deliveries (tenant_id, id)
);

CREATE TABLE delivery_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    credential_id uuid NOT NULL,
    generation integer NOT NULL CHECK (generation > 0),
    action text NOT NULL CHECK (action IN ('replay', 'destination_changed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id, delivery_id) REFERENCES deliveries (tenant_id, id),
    FOREIGN KEY (tenant_id, credential_id) REFERENCES tenant_credentials (tenant_id, id)
);

-- migrate:down
DROP TABLE delivery_audit;
DROP TABLE delivery_replay_keys;
DROP INDEX IF EXISTS delivery_outbox_claim_expiry_idx;
DROP INDEX IF EXISTS delivery_outbox_reconcile_idx;
ALTER TABLE delivery_outbox
DROP COLUMN updated_at,
DROP COLUMN reconcile_count,
DROP COLUMN last_reconciled_at,
DROP COLUMN last_error,
DROP COLUMN publish_attempts;
ALTER TABLE delivery_attempts
DROP COLUMN response_snippet;
DROP INDEX IF EXISTS deliveries_endpoint_unsent_rev_idx;
DROP INDEX IF EXISTS deliveries_tenant_backlog_idx;
DROP INDEX IF EXISTS deliveries_tenant_endpoint_page_idx;
DROP INDEX IF EXISTS deliveries_tenant_event_page_idx;
DROP INDEX IF EXISTS deliveries_tenant_state_page_idx;
DROP INDEX IF EXISTS events_tenant_page_idx;
ALTER TABLE endpoint_audit
DROP CONSTRAINT IF EXISTS endpoint_audit_tenant_credential_fk;
DROP INDEX IF EXISTS endpoints_previous_secret_expiry_idx;
DROP INDEX IF EXISTS endpoints_tenant_status_page_idx;
ALTER TABLE endpoints
DROP CONSTRAINT IF EXISTS endpoints_previous_secret_complete_chk,
DROP COLUMN circuit_opened_at;
ALTER TABLE tenant_credentials
DROP CONSTRAINT IF EXISTS tenant_credentials_tenant_id_id_key;
