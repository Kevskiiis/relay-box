# Relay Box

Relay Box is a security-focused, multi-tenant **signed webhook delivery and dead-letter engine** written in Python 3.12. It accepts events over a versioned HTTP API, persists delivery intent transactionally in PostgreSQL, publishes stable job IDs to Redis Streams, and dispatches HMAC-signed HTTPS webhooks from isolated worker processes.

The codebase follows a **modular monolith** layout under `src/relay_box/`: every domain module (`tenants`, `endpoints`, `events`, `deliveries`, `dispatcher`) owns its tables and exposes a uniform `schemas.py` / `repository.py` / `service.py` structure, enforced by 11 `import-linter` contracts.

## Architecture

```mermaid
flowchart LR
    Client["Tenant / Producer"]
    API["relay-api\n(FastAPI HTTP boundary)"]
    PG[("PostgreSQL\n(source of truth + outbox)")]
    Pub["relay-publisher\n(SKIP LOCKED outbox + reconciler)"]
    Redis[("Redis Cluster\n(Streams queue + rate limits)")]
    Worker["relay-worker\n(fenced claims + SSRF transport)"]
    Dest["Customer HTTPS Endpoint"]

    Client -->|"POST /v1/events\nBearer + Idempotency-Key"| API
    API -->|"Single TX: event + deliveries + outbox"| PG
    API -.->|"Fail-closed rate limits\n(optional separate cluster)"| Redis
    Pub -->|"Claim lease"| PG
    Pub -->|"XADD v1 job ID"| Redis
    Redis -->|"XREADGROUP / XAUTOCLAIM"| Worker
    Worker -->|"Fenced claim + commit outcome"| PG
    Worker -->|"Pinned IP + TLS SNI\nHMAC-SHA256"| Dest
```

- **At-least-once delivery:** Receivers deduplicate using the stable `X-Webhook-Delivery` header.
- **No secrets or payloads in Redis:** Stream entries contain only `{v, delivery_id, generation}`.
- **Strict process isolation:** The API never sends customer webhooks; workers never import FastAPI/Starlette; cross-module SQL `JOIN`s are eliminated.

## Key Capabilities

- **Multi-tenant security:** High-entropy Bearer API keys stored as SHA-256 digests, live revocation checks, pre-validation scope authorization (`require_scoped_tenant`), HMAC-bound opaque pagination cursors, strict JSON bounds, and structured audit logs.
- **Reliable ingestion & fan-out:** Single-transaction persistence of event, planned deliveries, and `delivery_outbox` rows; idempotency conflict detection (`409`); strong `ETag` / `If-Match` concurrency checks (`412` / `428`).
- **Resilient dispatch:** `SKIP LOCKED` outbox leasing, jittered exponential backoff, cooldown-gated reconciliation, background lease renewal, circuit breakers, destination-revision fencing, dead-letter replay, bounded retention pruning, and opt-in fail-safe Redis Stream trimming.
- **Outbound SSRF & signing defenses:** Worker-only HTTPS `:443`, public-IP policy, pinned IP resolution, hostname-verified TLS SNI, disabled redirects, 2 KiB response snippet cap, and AES-256-GCM encrypted signing secrets with 24-hour dual-sign rotation plus emergency `revoke-previous-secret`.

## Quick Start

```sh
uv sync --locked
cp .env.example .env
# Start PostgreSQL and Redis Cluster (see dev/README.md)
uv run relay-migrate upgrade

# Run each process independently:
uv run relay-api
uv run relay-publisher
uv run relay-worker
```

A Microsoft Python 3.12 Dev Container configuration is provided under [.devcontainer/](.devcontainer/) (uses `mcr.microsoft.com/devcontainers/python:3.12` + pinned `uv==0.14.0`).

### Operator CLI (`relay-cli`)

```sh
uv run relay-cli --operator ops-user create-tenant "Example tenant"
uv run relay-cli --operator ops-user issue-key TENANT_ID --scope events:write --scope events:read
uv run relay-cli --operator ops-user revoke-key TENANT_ID CREDENTIAL_ID
uv run relay-cli --operator ops-user revoke-previous-secret TENANT_ID ENDPOINT_ID
```

## Documentation & Operational Artifacts

- [docs/openapi-v1.json](docs/openapi-v1.json) — Committed OpenAPI v1 contract (drift-checked in pytest)
- [docs/security-owasp-mapping.md](docs/security-owasp-mapping.md) — Line-by-line mapping to the OWASP REST Security Cheat Sheet
- [docs/queue-semantics.md](docs/queue-semantics.md) — Redis Streams schema, failure guarantees, and reconciliation semantics
- [docs/operations-runbook.md](docs/operations-runbook.md) — Runtime hardening, least-privilege roles, retention, and incident recovery
- [deploy/postgres-roles.sql](deploy/postgres-roles.sql) — Least-privilege PostgreSQL role & table-grant template
- [deploy/alerts/prometheus-alerts.yml](deploy/alerts/prometheus-alerts.yml) — Prometheus alert rules for outbox lag, queue health, and circuit breakers
- [examples/verify_webhook.py](examples/verify_webhook.py) — Minimal receiver example for HMAC verification and delivery ID deduplication

## Verification Status

| Check | Status |
| --- | --- |
| `ruff format --check` & `ruff check` | Verified passing |
| `mypy --strict` (`src/relay_box`, `tests`, `scripts`, `examples`) | Verified passing |
| `PYTHONPATH=src lint-imports` (11 architectural contracts) | Verified passing |
| Unit, OpenAPI drift, & ASGI API contract tests (`pytest -m 'not services'`) | Verified passing |
| Live PostgreSQL + Redis Cluster tests (`pytest -m services`, migrations, failover, container smoke) | Implemented; pending Docker execution phase |

## Tests and Quality Checks

```sh
uv run ruff check src tests scripts examples
uv run ruff format --check src tests scripts examples
uv run mypy src/relay_box tests scripts examples
PYTHONPATH=src uv run lint-imports
uv run pytest -q -m 'not services'

# With isolated PostgreSQL + Redis Cluster running:
uv run pytest -q -m services
sh scripts/check-package.sh
sh scripts/check-containers.sh
```

## Key Configuration

Settings use the `RELAY_BOX_` prefix with `__` for nesting (lists/objects as JSON):

| Variable | Purpose |
| --- | --- |
| `RELAY_BOX_APP__ENV` | `development`, `test`, or `production` |
| `RELAY_BOX_APP__ALLOWED_HOSTS` | Explicit JSON array of hostnames (required in production) |
| `RELAY_BOX_DATABASE__DSN` | Runtime PostgreSQL DSN |
| `RELAY_BOX_DATABASE__MIGRATION_DSN` | Separate schema-owner DSN for `relay-migrate` |
| `RELAY_BOX_REDIS__CLUSTER_NODES` | Primary Redis Cluster seeds (durable Streams queue) |
| `RELAY_BOX_RATE_LIMIT_REDIS__CLUSTER_NODES` | Optional dedicated Redis Cluster for rate limiting |
| `RELAY_BOX_SECRETS__KEYS_JSON` | JSON map of key IDs to base64 32-byte AES-256-GCM keys |
| `RELAY_BOX_SECRETS__ACTIVE_KEY_ID` | Active encryption key ID |
| `RELAY_BOX_SECRETS__CURSOR_KEY` | Base64 key (>= 32 bytes) for HMAC-signed pagination cursors |
| `RELAY_BOX_RETENTION__STREAM_TRIM_ENABLED` | Opt-in fail-safe Redis stream trimming (default `false`) |
| `RELAY_BOX_OBSERVABILITY__METRICS_TOKEN` | Dedicated Bearer token enabling API `/metrics` |
