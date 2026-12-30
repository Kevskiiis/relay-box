# Relay Box foundation runbook

## What runs where

- API: `relay-api` (`python -m relay_box.apps.api`). Uvicorn does not apply its own forwarding policy; Relay Box accepts forwarding only from the configured IP addresses or networks. The ingress must strip untrusted forwarding headers and set its own. Keep host allowlists exact, set the edge request size/deadline to match the application, and avoid exposing metrics and readiness through the public listener.
- Publisher: `relay-publisher` (`python -m relay_box.apps.publisher`). Claims due rows from `delivery_outbox` and publishes stable delivery IDs to Redis Streams. Optional Prometheus export binds only to loopback.
- Worker: `relay-worker` (`python -m relay_box.apps.worker`). Does not import FastAPI and has no public listener. Optional Prometheus export binds only to loopback. Give only the delivery worker access to a restricted public HTTPS `:443` egress path; infrastructure egress and sink/collector access should be explicit. Deploy network rules at the host/orchestrator, not in application settings.
- Operator CLI: `relay-cli` (`python -m relay_box.apps.operator_cli`). Used to create active tenants and issue or revoke scoped API keys.
- Migrations: run `relay-migrate upgrade` once per deployment under the schema-owner role using `RELAY_BOX_DATABASE__MIGRATION_DSN`. Use separate runtime accounts with only connection, schema usage, and the table grants each process needs. Do not grant schema ownership or access to the migration table to runtime processes. For production connections configure certificate verification and Redis ACL credentials/TLS appropriate for the infrastructure; loopback remapping is development-only.

See [docs/operations-runbook.md](./operations-runbook.md), [docs/queue-semantics.md](./queue-semantics.md), and [docs/security-owasp-mapping.md](./security-owasp-mapping.md) for the current Sprint 1 architecture, recovery procedures, and security controls.

### Local smoke

After starting [Compose](../dev/README.md), run migrations and verify the API, publisher, and worker entrypoints:

```sh
export RELAY_BOX_DATABASE__DSN='postgresql://relay_box:relay-box-dev@127.0.0.1:5432/relay_box'
export RELAY_BOX_REDIS__CLUSTER_NODES='["redis://127.0.0.1:7001"]'
export RELAY_BOX_REDIS__REMAP_HOST=127.0.0.1
uv run relay-migrate upgrade
uv run relay-api
```

Check `/healthz` and `/readyz`. Note: the historical decision section below documents the initial foundation design before Sprint 1 adopted Redis Streams with PostgreSQL outbox reconciliation.

## Decision: PostgreSQL owns delivery coordination

The foundation chooses an all-Python worker and a PostgreSQL intent/lease table.
This avoids needing a second runtime and does not assume interoperability with
BullMQ or support for running any particular Python queue on Redis Cluster.
PostgreSQL transactions persist intent; claims use row locks with skip-locked
selection, per-scope advisory serialization, and expiring ownership tokens.
Redis Cluster provides a bounded, best-effort wake-up list and the independent
distributed rate limiter. It never grants a job lease or stores durable job
results. The worker polls PostgreSQL even when Redis is partitioned, restarted,
or has evicted hints. A broker adapter can be reconsidered when actual workload
data justifies it, without changing the acceptance transaction.

For the synthetic slice, each worker handles at most one job at a time and each
scope gets at most one active lease across workers. A job handler has a deadline,
and transient failure schedules bounded exponential backoff with jitter from
the durable queue. Terminal synthetic rows are kept for inspection; before
enabling real ingestion, add retention, admission quotas and per-destination
budgets measured against the expected workload. Lease recovery does not make
external HTTP effects exactly once.

## Diagnose and recover

| Signal | Check and response |
| --- | --- |
| Liveness OK, readiness 503 | Check PostgreSQL connect/acquire/statement failures, Redis primary health and advertised addresses, required configuration, and deploy credentials. An unconfigured development API serves liveness but is not ready. |
| Rate limit 429 / 503 | 429 means quota exhausted and carries Retry-After. 503 on an enforced limit means Redis could not make a decision; restore service rather than bypassing the limiter. The liveness/readiness/metrics paths do not consume quota. |
| Work not progressing | Compare queue age, claim rate, expired leases, and worker readiness. Confirm migrations ran and check the PostgreSQL pool and capacity. Redis hints are optional; PostgreSQL scans remain authoritative. |
| Redis failover | Recheck slot coverage and routed client requests; monitor limiter failures until topology converges. Check that PostgreSQL work is still progressing. Never reset persisted cluster state automatically. |
| Worker shutdown | Stop routing/admitting new work at ingress before shutdown where applicable. Send SIGTERM and allow the configured drain budget plus resource cleanup. A terminated worker's claim can be reclaimed when its lease expires. |
| Migration failure | Stop the rollout and inspect the failed revision and lock/statement deadlines. Verify current revision and restore from backup or apply a forward fix as appropriate. Do not blindly run destructive downgrades on production data. |

API metrics are disabled unless a bearer token is configured in
`RELAY_BOX_OBSERVABILITY__METRICS_TOKEN`; worker metrics bind only to loopback
when explicitly configured. An OTLP HTTP exporter is optional; configure the
complete traces endpoint, isolate it on an approved network, and omit
authorization headers, payloads, and raw URLs from telemetry. Rejected browser
preflights use the CORS middleware's plain-text protocol response; application
admission errors use the flat JSON contract.

## Security contracts before shipping domain modules

- Configure signing keys through an external secret provider. Store the cipher
  format version, key ID, nonce and ciphertext. Bind authenticated context to
  canonical tenant and endpoint IDs. Rotate the active encryption key and retain
  old decrypt keys until their records and backups have migrated or expired.
- The delivery signature authenticates the exact raw bytes and timestamp.
  During rotation the worker emits both signatures. A valid timestamp bounds
  replay age but is not deduplication; receivers should track the stable
  `X-Webhook-Delivery` identity. The outbound transport performs one HTTPS
  request on port 443, retaining the original hostname for TLS verification,
  and does not reuse a connection across destinations or follow redirects.
- Host and network segmentation, ingress limits, and service-role grants are
  deployment requirements. The runtime image provides a non-root entrypoint;
  configure read-only mounts, dropped capabilities, and no-new-privileges in
  the deployment. Keep the production load baseline and thresholds open until
  tested against representative traffic and reviewed with the deployment owner.
