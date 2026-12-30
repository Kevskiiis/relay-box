# OWASP REST Security Cheat Sheet Mapping

This document maps the [OWASP REST Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html)
controls to Relay Box's implementation, tests, and deployment boundaries.

## Implemented Controls

| OWASP Control | Relay Box Implementation | Key Verification |
| --- | --- | --- |
| **Access Control / IDOR** | Fail-closed Bearer resolution and pre-validation scope checks (`require_scoped_tenant`) in `src/relay_box/api/auth.py`; `tenant_id` filtering + composite tenant FKs in PostgreSQL; `404` for missing/foreign IDs; HMAC-bound opaque pagination cursors. | `tests/integration/api/test_v1_contracts.py`, `tests/unit/core/test_validation.py` |
| **API Keys** | High-entropy random keys (`rb_` + 32 CSPRNG bytes) transmitted only via `Authorization: Bearer`; SHA-256 digest stored at rest; live expiration/revocation lookup without auth caching; one-time signing-secret disclosure. | `tests/unit/core/test_security.py`, `tests/unit/modules/tenants/test_service.py` |
| **HTTP Methods** | Explicit method declarations per FastAPI route (`405` + `Allow` on unsupported verbs); bodyless routes (`/rotate-secret`, `/replay`) reject unexpected bodies with `400`. | `tests/integration/api/test_policy.py`, `tests/integration/api/test_v1_contracts.py` |
| **Input Validation** | `extra="forbid"` Pydantic DTOs; bounded body streaming (`256 KiB` + timeout); strict JSON rejecting duplicate keys, `NaN`/`Infinity`, nesting depth > 32, keys > 256 chars, and containers > 1,000 items (`src/relay_box/core/validation.py`); exact `Host` allowlist. | `tests/unit/core/test_validation.py`, `tests/integration/api/test_policy.py` |
| **Validate Content Types** | `Content-Type: application/json` and `identity`/absent `Content-Encoding` enforced in `src/relay_box/api/middleware/policy.py` (including explicit non-JSON headers on empty bodies); `415` on mismatch. | `tests/integration/api/test_policy.py` |
| **Sensitive Info in URLs** | No credentials read from query strings; `/v1/` rejects credential-like query parameters (`api_key`, `apikey`, `access_token`, `token`, `secret`, `signing_secret`, `authorization`, `password`) with `400` without logging values. | `tests/integration/api/test_policy.py` |
| **Error Handling** | Flat sanitized `ErrorResponse` (`code`, `message`, `request_id`, `details`) in `src/relay_box/api/errors.py`; no stack traces, SQL errors, or echoed input values. | `tests/integration/api/test_foundation.py` |
| **Audit Logs** | Structured JSON events with `correlation_id` and recursive secret/payload/snippet redaction (`src/relay_box/observability/logging.py`): `auth_failed`, `authz_denied`, `metrics_auth_failed`, `query_secret_rejected`, `request_rejected_host`, plus DB audit tables (`tenant_operator_audit`, `endpoint_audit`, `delivery_audit`). | `tests/unit/observability/test_logging.py`, `tests/integration/api/test_policy.py` |
| **Security Headers** | `Cache-Control: no-store`, `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, stripped `Server` header, and HTTPS-only HSTS (`src/relay_box/api/middleware/security_headers.py`). | `tests/integration/api/test_policy.py`, `tests/integration/api/test_v1_contracts.py` |
| **CORS** | Disabled by default (`cors_origins = ()`); restricted to `GET`, `HEAD`, `OPTIONS`, `PATCH`, `POST`; production rejects wildcards and requires exact `https://` origins (`src/relay_box/config/settings.py`). | `tests/unit/config/test_settings.py`, `tests/integration/api/test_policy.py` |
| **Management Endpoints** | Interactive docs/OpenAPI disabled by default in production; `/metrics` disabled unless `RELAY_BOX_OBSERVABILITY__METRICS_TOKEN` is configured, verified in constant time, and subject to IP rate limiting. | `tests/integration/api/test_policy.py`, `tests/integration/api/test_v1_contracts.py` |
| **SSRF (Outbound Webhooks)** | Worker-only HTTPS `:443` dispatch with public-address resolution check, pinned IP connection, verified TLS SNI, disabled redirects, and 2 KiB response cap (`src/relay_box/worker/transport.py`). | `tests/unit/core/test_url_policy.py`, `tests/unit/worker/test_transport.py` |

## Intentionally Out of Scope / Deployment-Enforced

| OWASP Item | Rationale |
| --- | --- |
| **JWT validation** | Not applicable — Relay Box uses opaque high-entropy Bearer API keys backed by PostgreSQL digests, not JWTs. |
| **TLS termination & HTTP→HTTPS redirect** | Enforced at the trusted TLS-terminating ingress. `ProxyHeadersMiddleware` honors `X-Forwarded-Proto` only from configured `trusted_proxies`. |
| **HSTS `includeSubDomains` / `preload`** | Owned by the deployment domain operator so unrelated subdomains are not unexpectedly pinned to HTTPS. |
| **Internal port separation for `/readyz` & `/metrics`** | Restricted at the ingress/network layer. `/readyz` and `/metrics` are excluded from OpenAPI schema; `/metrics` additionally enforces Bearer auth and IP rate limiting. |
| **Public `/healthz` version field** | Retained to preserve existing smoke/readiness contracts (`scripts/smoke_api.py`). Keep `/healthz` off untrusted public routes at ingress if version hiding is required. |
| **CORS `allow_credentials`** | Not needed — the API uses Bearer headers, never cookies. |
