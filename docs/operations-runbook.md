# Relay Box Sprint 1 Operations Runbook (S1.6)

## Processes and entrypoints

| Process | Entrypoint | Network / Listener | Outbound Egress |
| --- | --- | --- | --- |
| FastAPI API | `relay-api` (`python -m relay_box.apps.api`) | HTTP `:8000` (trusted ingress only); `/readyz` and `/metrics` restricted | PostgreSQL, Redis Cluster, optional OTLP |
| Outbox Publisher | `relay-publisher` (`python -m relay_box.apps.publisher`) | No public listener; optional loopback Prometheus (`RELAY_BOX_DISPATCHER__METRICS_LOOPBACK_PORT`) | PostgreSQL, Redis Cluster, optional OTLP |
| Delivery Worker | `relay-worker` (`python -m relay_box.apps.worker`) | No public listener; optional loopback Prometheus (`RELAY_BOX_WORKER__METRICS_LOOPBACK_PORT`) | PostgreSQL, Redis Cluster, public HTTPS `:443` only, optional OTLP |
| Operator CLI | `relay-cli` (`python -m relay_box.apps.operator_cli`) | Local/bastion invocation only | PostgreSQL |
| Migrations | `relay-migrate upgrade` | One-shot job | PostgreSQL (schema owner) |

## Least-privilege runtime hardening

- Run all containers as non-root (`10001:10001`), read-only root filesystem,
  dropped Linux capabilities (`cap_drop: [ALL]`), and `no-new-privileges`.
- Never reuse development Compose credentials outside local development.
- Provision separate database roles:
  - Migration role (`RELAY_BOX_DATABASE__MIGRATION_DSN`): schema owner.
  - API role: `SELECT/INSERT/UPDATE` on `tenants` (read), `tenant_credentials`
    (read), `endpoints`, `endpoint_create_keys`, `endpoint_audit`, `events`,
    `deliveries`, `delivery_attempts` (read), `delivery_replay_keys`,
    `delivery_audit`, `delivery_outbox` (`INSERT`, `UPDATE` on resume).
  - Publisher role: `SELECT/UPDATE` on `delivery_outbox`, `SELECT` on
    `deliveries`, `UPDATE` on `endpoints` (expired previous secret purge only).
  - Worker role: `SELECT/UPDATE` on `deliveries`, `INSERT` on
    `delivery_attempts`, `INSERT/UPDATE` on `delivery_outbox`, `SELECT/UPDATE`
    on `endpoints` (circuit state only), `SELECT` on `events`.
- Supply `RELAY_BOX_SECRETS__KEYS_JSON`, `RELAY_BOX_SECRETS__ACTIVE_KEY_ID`, and
  `RELAY_BOX_SECRETS__CURSOR_KEY` through an external secret manager. Rotate
  encryption keys by adding the new key, switching `ACTIVE_KEY_ID`, and
  retaining old decryption keys until records and backups migrate or expire.
- Apply [deploy/postgres-roles.sql](../deploy/postgres-roles.sql) with secret-manager
  passwords instead of running processes as a schema owner.
- For high-scale deployments, configure `RELAY_BOX_RATE_LIMIT_REDIS__CLUSTER_NODES`
  so rate-limit traffic runs on a separate cluster from the `noeviction` Redis
  Streams delivery queue.
- **Retention & trimming invariants:**
  - `RELAY_BOX_RETENTION__OUTBOX_PUBLISHED_RETENTION_DAYS` (default `14`) only
    prunes already-published outbox rows whose deliveries are terminal.
  - Never expire `events.idempotency_key` before the advertised safe retry window.
  - Stream trimming (`RELAY_BOX_RETENTION__STREAM_TRIM_ENABLED`) is opt-in and
    refuses to trim whenever unacknowledged PEL entries exist.
- Load [deploy/alerts/prometheus-alerts.yml](../deploy/alerts/prometheus-alerts.yml)
  into Prometheus/Alertmanager to monitor backlog age, publish errors, pending
  entries, poison messages, circuit opens, and process readiness.
- Restrict outbound HTTPS `:443` egress exclusively to the delivery worker
  network policy; block private, loopback, link-local, multicast, reserved, and
  metadata CIDRs at the network layer in addition to worker SSRF pinning.

## Key metrics (bounded cardinality)

- **API:** `relay_http_requests`, `relay_http_request_seconds`,
  `relay_rate_limit`, `relay_dependency_failures`, `relay_db_acquire_seconds`.
  Note: `/metrics` is subject to the IP rate limiter to throttle failed scrape
  auth attempts; ensure Prometheus scrape intervals fit within
  `RELAY_BOX_RATE_LIMIT__REQUESTS` / `WINDOW_SECONDS`.
- **Publisher:** `relay_publisher_ready`, `relay_outbox_publish{outcome}`,
  `relay_outbox_reconciled`, `relay_outbox_pending`,
  `relay_outbox_oldest_age_seconds`.
- **Worker:** `relay_worker_ready`, `relay_delivery_attempts{outcome}`,
  `relay_delivery_latency_seconds`, `relay_delivery_inflight`,
  `relay_worker_oldest_eligible_seconds`, `relay_queue_pending`,
  `relay_queue_invalid_messages`, `relay_endpoint_circuit_opened`.

No metric label or log field may contain tenant IDs, API keys, signing secrets,
destination URLs, payloads, or receiver response snippets.

## Recovery procedures

1. **Redis failover:** Confirm cluster slot coverage and primary roles. API
   events remain durable in PostgreSQL (`delivery_outbox`). Watch
   `relay_outbox_publish{outcome="failed"}` recover to `"published"` and monitor
   `relay_outbox_reconciled` for any lost writes recovered after failover.
2. **Complete queue wipe / rebuild:** Do not replay raw events. Recreate the
   stream and consumer group (automatic on publisher/worker startup via
   `initialize()`). Reconciler batches (`reconcile_after_seconds`) or an
   operator SQL reset of `delivery_outbox.published_at = NULL` for due,
   unclaimed, `pending`/`retrying` deliveries will safely rebuild the queue.
3. **Poison / unsupported stream messages:** Watch `relay_queue_invalid_messages`
   and grep `queue_invalid_message` for `message_id`. Inspect the entry in Redis
   before manually acknowledging or moving it to a quarantined stream.
4. **Duplicate delivery complaints:** Confirm the receiver deduplicates on
   `X-Webhook-Delivery`. Explain that webhook delivery is at-least-once across
   worker crashes, Redis redeliveries, and manual replays (which preserve the
   stable delivery ID).
5. **Compromised endpoint signing secret:** Use `POST /v1/endpoints/{id}/rotate-secret`
   for routine 24-hour dual-sign rotation. For emergency revocation, pause the
   endpoint immediately, issue a rotation, and run:
   `relay-cli --operator <id> revoke-previous-secret <tenant_id> <endpoint_id>`
   to clear the compromised `previous_*` slot immediately.
6. **PostgreSQL restore:** Stop API, publisher, and worker before restoring to
   a consistent point-in-time snapshot. Verify migrations via `relay-migrate status` (`0008_drop_legacy_work`),
   start publisher (reconciliation rebuilds any missed Redis jobs), then worker,
   then API.
