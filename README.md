# Relay Box

FastAPI service for the Signed Webhook Delivery & Dead-Letter Engine.

## Requirements

- Python 3.12+
- [uv](https://docs.astral.sh/uv/)

## Development

Install the locked dependencies and start the API with:

```bash
uv sync --locked
uv run uvicorn src.main:app --reload --no-proxy-headers --no-access-log --no-server-header
```

The API is available at `http://127.0.0.1:8000`. The health check is exposed at
`GET /health`; versioned liveness is at `/healthz`, and interactive OpenAPI
documentation is at `/docs`.

The root [VERSION](VERSION) sets build and API version metadata. Settings are
validated on startup from `RELAY_BOX_` environment variables, with `__` for
nested fields and JSON arrays for list values. The scaffold starts without
external services in development. Production configuration requires a
PostgreSQL DSN, Redis cluster seeds, and an explicit host allowlist:

- `RELAY_BOX_APP__ENV=production`
- `RELAY_BOX_APP__ALLOWED_HOSTS='["relay.example.com"]'`
- `RELAY_BOX_DATABASE__DSN` (secret PostgreSQL URL)
- `RELAY_BOX_REDIS__CLUSTER_NODES='["redis://redis-1:7001"]'`

See the [local infrastructure guide](dev/README.md) to run Redis and PostgreSQL,
and the [foundation runbook](docs/foundation-runbook.md) for migrations, readiness,
the synthetic worker, queue semantics, and deployment checks. The tenant and
webhook domain endpoints are not part of this foundation.

Run the foundation checks:

```sh
uv run ruff check src tests scripts
uv run ruff format --check src tests scripts
uv run mypy src tests scripts
uv run lint-imports
uv run pytest -q -m 'not services'
sh scripts/check-package.sh
```

### Tenant operator CLI

Configure `RELAY_BOX_DATABASE__DSN` for an operator database account and run
`python -m src.modules.tenants.cli --operator OPERATOR create-tenant NAME`.
Issue a credential with `--operator OPERATOR issue-key TENANT_ID --scope events:write`
(repeat `--scope` for additional capabilities; optionally specify `--expires-at`
with a timezone-aware ISO 8601 timestamp). The JSON output contains the key only
once; store it securely. Revoke it with `--operator OPERATOR revoke-key TENANT_ID
CREDENTIAL_ID`. Operator identity and successful changes are recorded without keys;
restrict access to the CLI and its database credentials to trusted operators.
