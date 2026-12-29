# ENGINEERING_PRINCIPLES.md (AI Coding Guidelines)

Follow these rules strictly for all code, refactors, and tests in this repository. If a requested change conflicts with any principle below, pause and flag the conflict before writing code.

> **Note on Examples:** Any routes, filenames, headers, or table names mentioned in parentheses as examples are **illustrative only**—they are not fixed requirements or instructions to implement those exact names. Always follow the current codebase schema and API contract.

---

## 1. Organized (Structure & Boundaries)
- **Strict public surface:** Cross-module imports are ONLY allowed from a module's public interface and schema files (e.g., `interface.py` and `schemas.py`). Never import another module's repository, service, router, or internal helpers.
- **Unidirectional dependency flow:** Dependencies must flow strictly downward from entrypoints → API/observability/routers → domain services → repositories → infrastructure/security → foundation (`config`/`core`).
- **No circular imports.**
- **Process isolation:**
  - HTTP boundary components (`api/`—middleware, error handlers, CORS, HTTP schemas) may only be imported by the API entrypoint and route handlers.
  - Outbound delivery dispatchers may only be imported by the background worker entrypoint.
  - The API process must never make outbound HTTP requests to customer destinations.
- **Foundation stays pure:** Configuration and core primitives must never import from domain modules, `api/`, `infrastructure/`, or `observability/`.
- **Single-responsibility layers:** Keep routers (transport only), services (domain logic only), repositories (data access only), and interfaces (module contracts) strictly separated.

---

## 2. Scalable (Growth & Concurrency)
- **Stateless API and worker processes:** Never store session state, rate-limit counters, retry queues, or locks in process memory. All shared state lives in PostgreSQL or Redis so processes can scale horizontally.
- **Non-blocking ingestion:** State-mutating ingestion endpoints (for example, an event ingestion route) should persist the record, fan out work, enqueue background jobs, and return an accepted status immediately. Never perform outbound network I/O on the request path.
- **Per-tenant and per-domain fairness:** Enforce rate limiting and worker concurrency caps so a single noisy tenant or slow target domain cannot starve other tenants.
- **Bounded queries & pagination:** All list/collection endpoints (for example, routes listing endpoints or delivery history) must enforce pagination and a hard max page size—never return unbounded result sets.
- **Async I/O discipline:** Use async database, Redis, and HTTP clients consistently. Never run blocking CPU or I/O calls directly inside the async event loop.

---

## 3. Maintainable (Clarity & Evolution)
- **Naming standard:**

| Item | Convention | Examples |
| --- | --- | --- |
| Python packages, modules, and files | Lowercase `snake_case`, named for responsibility (no `helpers.py` or `misc.py` catch-alls). | `stream_queue.py`, `url_policy.py` |
| Classes, exceptions, and capitalized types | `PascalCase` noun describing the role; exceptions identify the failure. | `DeliveryClaim`, `TenantPrincipal`, `DestinationDenied` |
| Functions and methods | `snake_case` verb phrase (`get_` required, `find_` optional, `list_` bounded collection, action verb for side effects). | `find_active_endpoint`, `list_attempts`, `claim_delivery` |
| Variables and parameters | `snake_case` domain term with units where ambiguous; affirmative booleans; plural collections. | `tenant_id`, `retry_delay_seconds`, `response_bytes`, `is_paused`, `delivery_ids` |
| Constants and internal symbols | `UPPER_SNAKE_CASE` for constants; leading underscore for internals (never a substitute for import contracts). | `MAX_PAGE_SIZE`, `_decode_batch` |
| Tests and scripts | Name tests for behavior and condition; `snake_case` for Python scripts and `kebab-case` for shell scripts. | `test_replay_rejects_paused_endpoint`, `check-containers.sh` |

- **Domain vocabulary:** Distinguish tenants, endpoints, events, deliveries, attempts, generations, claims and outbox entries. Distinguish an API key from a webhook signing secret and a delivery from a Redis job. Avoid ambiguous abbreviations and prefer `delivery_id` over `id` when multiple IDs are in scope.
- **Readable responsibilities:** Give each file a clear purpose and each function one clear responsibility. Document non-obvious invariants and failure boundaries, not what the code already says. Preserve externally visible identifiers, HTTP paths, JSON keys, env vars, Redis keys, telemetry names, and migration revision IDs when refactoring.
- **One module per table:** Never write SQL `JOIN`s across tables owned by different modules. Fetch cross-module data through the owning module's public interface.
- **Explicit DTOs:** Pass typed Pydantic schemas across module boundaries—never raw database rows, cursors, or untyped `dict[str, Any]` payloads.
- **Full typing & linting:** Every new function, method, and public interface requires full Python type annotations. Keep code clean under `ruff` and static type-checking (`mypy`/`pyright`).
- **Package management:** Use `uv` (`uv add`, `uv run`, `uv sync`). Never edit `uv.lock` manually or fall back to `requirements.txt`.
- **Structured observability:** Use the centralized structured logger (never `print()`). Include correlation/request IDs and relevant entity IDs so operations are traceable end-to-end.
- **Minimal diffs & mirrored tests:** Avoid refactoring unrelated modules or adding new dependencies without asking first. Mirror the source package layout under `tests/` with fast unit tests for services and integration tests for repositories/routers.

---

## 4. Reliable (Fault Tolerance & Recovery)
- **Idempotency by default:** Write endpoints with external side effects (for example, event ingestion routes) should verify a tenant-scoped idempotency key before creating downstream jobs so retries never produce duplicate side effects.
- **Atomic state transitions:** Persist primary records and their fanned-out work records inside a single database transaction before acknowledging the request.
- **Explicit retry & dead-letter policy:**
  - Retry transient failures (e.g., `5xx`, `408`, `429`, timeouts) with exponential backoff and random jitter.
  - Treat permanent `4xx` client errors as non-retryable and move them directly to a dead-letter state.
  - Trip circuit breakers after sustained consecutive failures so dead destinations do not exhaust worker capacity.
- **Strict timeouts everywhere:** Never use default infinite timeouts on outbound HTTP calls, DB queries, or Redis operations. Always set explicit connect and read timeouts.
- **Fail explicitly:** Never swallow exceptions with bare `except:` blocks or return `None` silently on unexpected failures.

---

## 5. Secure (Defense in Depth)
- **Mandatory tenant scoping:** Every repository query on a tenant-owned table MUST accept `tenant_id` as an explicit parameter and filter by it in the `WHERE` clause.
- **Secrets & credentials:**
  - Store only cryptographic hashes of API keys—never raw keys.
  - Encrypt signing secrets at rest (e.g., AES-256-GCM).
  - Use constant-time comparison (`hmac.compare_digest`) for signature verification.
  - Never log authorization headers, API keys, webhook secrets, or raw signatures.
- **SSRF & egress protection (Worker):**
  - Enforce `https://` in production.
  - Resolve DNS before connecting, block loopback/private/link-local IP ranges, and pin the resolved IP on the connection.
  - Disable automatic HTTP redirects.
- **Input/Output bounds:** Enforce max inbound request body size, truncate stored response snippets (e.g., 2 KB max as a baseline example), and never expose stack traces or internal SQL details in API error responses.
- **Hardened runtime:** Design services to run as non-root users with read-only filesystems, dropped Linux capabilities, and environment-injected secrets.

---

## 6. Pre-Finish Checklist (For AI Agents)
Before finishing any task, verify:
1. No cross-module repository imports, cross-module SQL joins, or circular imports were introduced.
2. No blocking calls, unbounded queries, or in-memory state were added to the API or worker.
3. Every tenant-scoped query requires and filters by `tenant_id`.
4. New outbound calls have SSRF checks, disabled redirects, and explicit timeouts.
5. `ruff`, type-checking, `import-linter`, and relevant `pytest` tests pass via `uv run`.
