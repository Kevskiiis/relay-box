# Relay Box

Relay Box is a security-focused, multi-tenant signed webhook delivery and dead-letter engine. It accepts events over a versioned HTTP API, persists delivery intent in PostgreSQL, publishes work through Redis Streams, and dispatches signed HTTPS requests from separate worker processes.

The codebase is a modular monolith: tenant, endpoint, event, delivery, and dispatcher capabilities have clear module ownership while API, publisher, worker, and operator commands run as distinct processes. Delivery is at least once; receivers should deduplicate using the stable delivery identifier.

## Current capabilities

- Tenant-scoped API credentials, operator provisioning, and credential revocation.
- Endpoint registration, listing, updates, pause/resume, and signing-secret rotation.
- Idempotent event ingestion with transactionally persisted delivery and outbox intent.
- Delivery and attempt inspection, plus eligible dead-letter replay.
- Redis Streams publication/consumption, fenced PostgreSQL delivery claims, bounded retries, and dead-letter state.
- HMAC webhook signatures, encrypted endpoint secrets, URL/SSRF protections, bounded HTTP transport, and structured operational telemetry.

## Requirements

- Python 3.12 or later
- [uv](https://docs.astral.sh/uv/)
- PostgreSQL
- Redis Cluster (for the local development stack, one primary and one replica)

## Local development

Install the locked dependencies:

```sh
uv sync --locked
```

Copy [.env.example](.env.example) to `.env` and adjust local values if needed. The example uses the local PostgreSQL and two-node Redis addresses described in [dev/README.md](dev/README.md). The `.env` file is ignored by Git; do not commit secrets or reuse development credentials in production.

Start PostgreSQL and the local Redis test cluster using the commands in [dev/README.md](dev/README.md). Apply database migrations:

```sh
uv run alembic -c alembic.ini upgrade head
```

Run each application process in its own terminal:

```sh
uv run relay-api
uv run relay-publisher
uv run relay-worker
```

The API listens on `http://127.0.0.1:8000` when run with Uvicorn's default settings. In development, interactive API docs are available at `/docs`. Process liveness is available at `/healthz`; dependency readiness is at `/readyz`. Metrics are disabled unless a dedicated bearer token is configured.

## Configuration

Settings are read from environment variables prefixed with `RELAY_BOX_`. Nested settings use double underscores, for example `RELAY_BOX_DATABASE__DSN`. List and mapping values use JSON syntax. A local `.env` is optional; deployment environments or a secret manager should provide production settings.

Important settings include:

| Variable | Purpose |
| --- | --- |
| `RELAY_BOX_APP__ENV` | Select `development`, `test`, or `production`. |
| `RELAY_BOX_APP__ALLOWED_HOSTS` | Explicit JSON array of accepted hostnames; required explicitly in production. |
| `RELAY_BOX_DATABASE__DSN` | Runtime PostgreSQL connection string. |
| `RELAY_BOX_DATABASE__MIGRATION_DSN` | Optional separate migration-role connection string. |
| `RELAY_BOX_REDIS__CLUSTER_NODES` | JSON array of Redis Cluster seed URLs. |
| `RELAY_BOX_REDIS__PASSWORD` | Optional Redis authentication secret. |
| `RELAY_BOX_SECRETS__KEYS_JSON` | JSON object mapping encryption key IDs to base64-encoded 32-byte keys. |
| `RELAY_BOX_SECRETS__ACTIVE_KEY_ID` | Key ID used for new encrypted endpoint secrets. |
| `RELAY_BOX_SECRETS__CURSOR_KEY` | Base64-encoded random key of at least 32 bytes for signed pagination cursors. |
| `RELAY_BOX_OBSERVABILITY__METRICS_TOKEN` | Optional dedicated bearer token to enable API metrics. |

Generate independent random key material for encryption and cursor signing. Configure production credentials through a secret manager; never use sample values from [.env.example](.env.example) in production. See [docs/operations-runbook.md](docs/operations-runbook.md) for service roles, runtime boundaries, metrics, and recovery guidance.

## Tenant and credential administration

Provision tenants and scoped API credentials with the operator CLI. Use an operator identity appropriate to your environment:

```sh
uv run relay-cli --operator YOUR_OPERATOR create-tenant "Example tenant"
uv run relay-cli --operator YOUR_OPERATOR issue-key TENANT_ID --scope events:write
uv run relay-cli --operator YOUR_OPERATOR revoke-key TENANT_ID CREDENTIAL_ID
```

Repeat `--scope` to grant additional capabilities. The CLI prints a newly issued API key once; store it securely. Do not pass credentials in URLs or commit them to source control.

## API overview

Versioned tenant routes are under `/v1`. The API supports endpoint management, event ingestion, delivery lookup, attempt history, and replay. Requests use bearer credentials with the capability required by each operation. Event ingestion and replay use `Idempotency-Key`; endpoint updates and secret rotation use `If-Match` preconditions.

See the generated OpenAPI document at `/openapi.json` when docs are enabled, and the route definitions under [src/relay_box/api/v1](src/relay_box/api/v1). Public error responses use stable error codes and request IDs. Tenant IDs supplied by clients do not grant access; resources are scoped to the authenticated tenant.

## Architecture and operations

- **API:** validates and authorizes requests, commits events/deliveries/outbox state, and never sends customer webhooks.
- **Publisher:** leases due outbox entries in bounded batches and publishes versioned delivery identifiers to Redis Streams.
- **Worker:** claims eligible deliveries in PostgreSQL, signs and sends HTTPS requests with SSRF defenses, records attempts, and acknowledges queue messages after durable state changes.
- **PostgreSQL:** authoritative record for tenants, endpoint configuration, events, delivery state, attempts, and dispatch intent.
- **Redis:** persistent asynchronous delivery queue and distributed rate-limit backend. PostgreSQL reconciliation is used to recover queue publication gaps.

See [docs/queue-semantics.md](docs/queue-semantics.md), [docs/operations-runbook.md](docs/operations-runbook.md), and [dev/README.md](dev/README.md) for queue behavior, operational recovery, and local infrastructure details.

## Tests and quality checks

Run the fast checks:

```sh
uv run ruff check src tests scripts
uv run ruff format --check src tests scripts
uv run mypy src tests scripts
uv run lint-imports
uv run pytest -q -m 'not services'
sh scripts/check-package.sh
```

Service integration tests require PostgreSQL and Redis Cluster:

```sh
uv run pytest -q -m services
```

## Security notes

Use HTTPS at the trusted ingress in production. Keep operator, API, publisher, worker, and migration database privileges narrowly scoped. The worker is the only process that should have public HTTPS egress. Secure Redis and PostgreSQL network access, configure backups and tested restore procedures, and keep signing/encryption keys in an external secret manager. Webhook delivery is at least once, so receiving systems should deduplicate by the stable delivery ID.
