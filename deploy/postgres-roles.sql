-- Least-privilege PostgreSQL role template for Relay Box.
-- Replace placeholder passwords via your secret manager before applying.
-- Run relay-migrate strictly as relay_migrator (RELAY_BOX_DATABASE__MIGRATION_DSN).

CREATE ROLE relay_migrator LOGIN PASSWORD 'REPLACE_WITH_MIGRATOR_SECRET';
CREATE ROLE relay_api LOGIN PASSWORD 'REPLACE_WITH_API_SECRET';
CREATE ROLE relay_publisher LOGIN PASSWORD 'REPLACE_WITH_PUBLISHER_SECRET';
CREATE ROLE relay_worker LOGIN PASSWORD 'REPLACE_WITH_WORKER_SECRET';
CREATE ROLE relay_operator LOGIN PASSWORD 'REPLACE_WITH_OPERATOR_SECRET';

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO relay_migrator;
GRANT USAGE ON SCHEMA public TO relay_api, relay_publisher, relay_worker, relay_operator;

-- API process: tenant-scoped reads/writes; never mutates operator audit tables.
GRANT SELECT ON tenants, tenant_credentials TO relay_api;
GRANT SELECT, INSERT, UPDATE ON endpoints TO relay_api;
GRANT SELECT, INSERT ON endpoint_create_keys, endpoint_audit TO relay_api;
GRANT SELECT, INSERT ON events TO relay_api;
GRANT SELECT, INSERT, UPDATE ON deliveries TO relay_api;
GRANT SELECT ON delivery_attempts TO relay_api;
GRANT SELECT, INSERT ON delivery_replay_keys, delivery_audit TO relay_api;
GRANT INSERT, UPDATE ON delivery_outbox TO relay_api;

-- Outbox publisher: leases/publishes/reconciles/prunes outbox and performs
-- bounded expired-secret purges and stale-destination sweeps.
GRANT SELECT, UPDATE, DELETE ON delivery_outbox TO relay_publisher;
GRANT SELECT, UPDATE ON deliveries TO relay_publisher;
GRANT SELECT, UPDATE ON endpoints TO relay_publisher;

-- Delivery worker: claims/completes deliveries, records attempts, updates circuit state.
GRANT SELECT, UPDATE ON deliveries TO relay_worker;
GRANT INSERT ON delivery_attempts TO relay_worker;
GRANT INSERT, UPDATE ON delivery_outbox TO relay_worker;
GRANT SELECT, UPDATE ON endpoints TO relay_worker;
GRANT SELECT ON events TO relay_worker;

-- Operator CLI: tenant/credential lifecycle and emergency previous-secret revocation.
GRANT SELECT, INSERT, UPDATE ON tenants, tenant_credentials TO relay_operator;
GRANT INSERT ON tenant_operator_audit, endpoint_audit TO relay_operator;
GRANT SELECT, UPDATE ON endpoints TO relay_operator;
