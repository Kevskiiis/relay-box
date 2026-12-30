-- migrate:up
CREATE TABLE tenant_operator_audit (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id),
    credential_id uuid REFERENCES tenant_credentials(id),
    operator_id text NOT NULL CHECK (length(operator_id) BETWEEN 1 AND 200),
    action text NOT NULL CHECK (action IN ('tenant.create', 'credential.issue', 'credential.revoke')),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- migrate:down
DROP TABLE tenant_operator_audit;
