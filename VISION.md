# Relay Box: Product Vision and Architecture

## Purpose of this document

This document preserves the product intent and architectural blueprint for people and AI assistants working on Relay Box. It describes the **target**, not a claim that every feature is implemented. Consult the code and tests for current behavior. Keep this document current when decisions are made, and do not silently treat unresolved implementation choices as settled.

## Product vision

Relay Box is a security-first, multi-tenant, self-hostable **signed webhook delivery and dead-letter engine**: a lightweight alternative to services such as Svix or Hookdeck. It lets a parent application publish events without making fragile, blocking HTTP calls to each of its customers. Relay Box persists accepted events, determines which endpoints subscribe to them, schedules asynchronous deliveries, signs requests, retries transient failures, records attempts, and gives operators tools to inspect and replay failed deliveries.

The service is intended for applications that need reliable outbound webhooks without coupling their own request latency or availability to their customers' servers. A tenant represents an application or account using Relay Box; that tenant manages its own destinations and sees only its own events and delivery history. A destination is an external HTTP endpoint belonging to a tenant's webhook consumer.

## Product principles

- **Asynchronous by design:** the ingestion API accepts and persists work without sending customer webhook requests in the request path.
- **Durable and observable:** accepted events and delivery state survive process restarts, and operators can understand each attempt and its outcome.
- **Tenant isolation:** authenticate requests, scope all access by tenant, and prevent cross-tenant references and data disclosure.
- **Security first:** authenticate API clients, protect signing secrets, defend against SSRF and DNS rebinding, and harden deployment boundaries.
- **Predictable delivery:** use explicit state transitions, bounded retries, jitter, circuit breaking, dead-lettering, and operator-controlled replay.
- **Self-hostable:** run the components in containers with straightforward configuration and externalized secrets.
- **Honest semantics:** webhook delivery is at least once, not exactly once. A receiver may process a request even if the worker crashes or times out before recording success; receivers need stable identifiers and deduplication.

## Technology direction and current status

The original blueprint named TypeScript, Fastify, Zod, PostgreSQL, Redis, BullMQ, and Docker. The subsequent explicit direction changed the API to **Python, FastAPI, Pydantic, and uv**. PostgreSQL, Redis, Docker, and a separate worker remain part of the intended architecture. The worker language and queue integration remain **open decisions**: do not assume a Python queue is wire-compatible with BullMQ or silently replace BullMQ. A TypeScript/BullMQ worker is one possible option; a Python-native worker and queue is another, subject to an explicit architectural decision.

The initial scaffold currently pins FastAPI `0.168.5` and Pydantic `2.14.4`, uses Python 3.12+ and uv, and contains health routes and security-header middleware. It does not yet implement the complete engine described here. Version pins and implementation details should be verified against the repository as it evolves.

## System boundaries

### Ingestion and management API

The FastAPI process handles tenant-authenticated endpoint management, validates inbound events, enforces idempotency, persists events and delivery records, and provides delivery inspection and replay APIs. It returns promptly after durable acceptance. **It must not call customer webhook destinations.** Internal persistence and queue coordination are permitted.

### Delivery worker

One or more separate worker processes consume scheduled delivery work, check endpoint state, safely resolve and connect to destinations, sign the exact request bytes, send the POST with bounded timeouts, record attempts, and decide whether to succeed, retry, or dead-letter. Worker throughput must be bounded and fair so one noisy tenant or destination cannot monopolize capacity.

### Shared infrastructure

PostgreSQL is the durable source of truth for tenants, endpoints, events, deliveries, and attempt history. Redis and a queueing system coordinate asynchronous work. Docker provides process and network isolation. The API and worker share only the infrastructure access they require.

**Database/queue consistency is essential:** a PostgreSQL transaction cannot atomically commit a Redis enqueue. Use a transactional outbox or an equivalently reliable design: commit the event, delivery rows, and enqueue intent together in PostgreSQL; publish asynchronously and retry publication; make publication and processing idempotent; and reconcile stranded work. A successful `202` means durable acceptance, not that every queue operation has already succeeded or any webhook has been delivered.

## Tenant and data model

The initial blueprint describes five core tables; names and additional operational fields may evolve through migrations. UUIDs are the preferred primary keys, and timestamps should be timezone-aware. Design indexes around tenant-scoped queries and the actual workload.

### Tenants

- `id`: UUID primary key.
- `name`: tenant or application name.
- `api_key_hash`: SHA-256 hash of a high-entropy API key; never persist or log the raw key. Key creation, rotation, revocation, and any key identifiers need an explicit management design.
- `created_at`: creation timestamp.

### Endpoints

- `id`: UUID primary key; `tenant_id`: foreign key to tenant.
- `url`: customer webhook destination.
- `events`: array of subscribed event types; `*` represents all event types. A GIN index supports matching.
- `status`: `active`, `paused`, or `circuit_open`.
- `secret_current`: encrypted current signing secret; `secret_previous`: optional encrypted prior secret.
- `secret_grace_expires_at`: optional end of dual-signature grace period.
- `consecutive_failures`: failure counter, initially zero.

Define concurrent updates, manual pause/resume, circuit recovery, and secret rotation carefully. In particular, an operator pause must not be accidentally cleared by an unrelated delivery completing. Define how a second rotation during an existing grace window behaves before implementing it.

### Events

- `id`: UUID primary key; `tenant_id`: foreign key.
- `idempotency_key`: caller-supplied key, unique within a tenant.
- `event_type`: event name.
- `payload`: JSONB payload; `created_at`: creation timestamp.

Events are immutable once accepted. Define the request contract and idempotency-key retention explicitly; if the same key is reused for a different request, return a clear conflict rather than silently treating different content as the original event. A unique constraint, not only an application-level pre-check, must protect concurrent ingestion.

### Deliveries

- `id`: UUID primary key; `event_id`, `endpoint_id`, and `tenant_id`: foreign keys.
- `state`: `pending`, `delivered`, `retrying`, or `dead_lettered`.
- `attempts_count`: number of actual attempts; `next_attempt_at`: scheduled retry time when applicable; `completed_at`: terminal completion time when applicable.
- Enforce one delivery per event/endpoint pair, and use database constraints or equivalent safeguards so event, endpoint, and delivery all belong to the same tenant.

Additional fields may be required for leases, queue generation, replay tracking, ordering, and reconciliation. Define state transitions and concurrency controls so duplicate jobs, worker crashes, and replay requests cannot corrupt delivery history.

### Delivery attempts

Append-only audit entries represent actual outbound attempts, including failures before a response:

- `id`: UUID primary key; `delivery_id`: foreign key; `attempt_number`.
- `http_status`: nullable when no HTTP response was received.
- `latency_ms`, bounded `response_body_snippet` (for example, 2 KiB), nullable `error_message`, and `created_at`.

Bound response reads before buffering and persistence; do not rely solely on truncating a fully downloaded response. Avoid leaking secrets or sensitive payloads in errors and logs. Define behavior for attempts interrupted by worker crashes; never claim an exact audit record for requests whose outcome is inherently unknown.

## Ingestion and fan-out

Target flow for `POST /v1/events`:

1. Authenticate `Authorization: Bearer <api_key>` and resolve the tenant. All downstream reads and writes are scoped to that tenant.
2. Validate the event with Pydantic and enforce a request body size limit, initially around 256 KiB. Validate event types and the `Idempotency-Key` header according to a documented contract.
3. Resolve an existing `(tenant_id, idempotency_key)` safely under concurrent requests. An identical repeat returns the original event ID with `200 OK` and creates no duplicate deliveries; a conflicting reuse should be rejected.
4. Within one database transaction, persist the immutable event and create one delivery per matching active tenant endpoint. A match means its subscriptions contain the event type or `*`. A PostgreSQL GIN index can support array membership queries.
5. Persist queue publication intent in that same transaction. A reliable publisher schedules the work and retries or reconciles failures. Queue messages should carry stable identifiers, not secrets; the worker reads authoritative current state from the database.
6. Return `202 Accepted`, the event ID, and the number of deliveries created. Zero matching endpoints is a valid accepted event unless the API contract later says otherwise.

Fan-out captures matching endpoints at ingestion time; define any future endpoint-edit semantics explicitly. The worker must recheck endpoint status immediately before a send, because an endpoint can be paused or its circuit opened after fan-out. Do not lose pending work while an endpoint is paused or its circuit is open.

## Worker execution and lifecycle

1. Claim a due delivery with concurrency-safe ownership or a lease. Treat queue messages as potentially duplicated and recheck delivery and endpoint state before sending.
2. Apply tenant/domain fairness and concurrency or rate limits. Exact scheduling and queue capabilities depend on the chosen implementation.
3. Validate destination and resolve DNS safely, as described below. Reject unsafe targets before any connection.
4. Serialize the payload to the exact bytes that will be sent, generate the timestamp and signature headers, then POST with strict connect and total response timeouts. Initial targets are approximately 3 seconds to connect and 5 seconds total; make limits explicit and configurable.
5. Never automatically follow redirects. Define a deliberate classification for `3xx` responses; do not silently treat them as successful delivery or follow them to another host.
6. Record the attempt and atomically update delivery and endpoint state as appropriate. Do not let stale workers overwrite newer replay or administrative decisions.

Initial response policy:

- `2xx`: mark delivered, record completion, and reset the endpoint's consecutive failure count subject to concurrency-safe ordering.
- `4xx` except `408` and `429`: treat as permanent by default and dead-letter; retain the response details within bounded limits.
- `5xx`, `408`, `429`, and transient network failures: retry with exponential backoff and random jitter, subject to a maximum attempts policy. Honor a valid, bounded `Retry-After` if the eventual implementation explicitly supports it.
- After the maximum attempts, transition to `dead_lettered`. An illustrative schedule is about 10 seconds, 1 minute, 5 minutes, 30 minutes, 2 hours, and 6 hours; reconcile the number of retries versus total attempts explicitly when implementing configuration.
- After a threshold such as 25 consecutive failures, open the endpoint circuit and stop dispatching additional requests to it. Define whether and how timed or manual recovery occurs, how pending jobs wait, and how concurrent attempts affect the counter.

An unsafe destination or invalid configuration must fail closed; define a non-retrying or operator-actionable classification for permanent policy failures. Persist scheduling and state in a way that survives Redis or worker restarts.

## Signing and receiver verification

Each outgoing request is signed with the endpoint's secret using HMAC-SHA256. The interoperability contract is:

1. Choose a Unix timestamp in seconds, as a decimal string.
2. Construct the signed bytes as the UTF-8 timestamp, a literal period, then the **exact raw JSON bytes sent on the wire**: `${timestamp}.${raw_json_body}`.
3. Compute HMAC-SHA256 using the endpoint secret and hex-encode the result.
4. Send `X-Webhook-Timestamp: <timestamp>` and `X-Webhook-Signature: t=<timestamp>,v1=<hex>`.
5. During a valid rotation grace window, sign the same timestamp and body with both current and previous secrets: `t=<timestamp>,v1=<current_hex>,v1=<previous_hex>`. The initial target grace window is 24 hours.

Receivers should parse the timestamp and all `v1` signatures, require the timestamp fields to agree, reject malformed signatures and timestamps outside an initial ±300-second tolerance, compute the expected HMAC from the raw received bytes, and compare valid-length digests in constant time. Verification must not parse and reserialize JSON before hashing. Timestamp tolerance limits replay age but **does not prevent repeated delivery within the window**: receivers must deduplicate using a stable event or delivery identifier. Include and document such an identifier in the future wire contract; specify its header or envelope and replay behavior before implementation.

Generate signing timestamps per attempt. Secret creation and rotation return the new plaintext secret only once; do not put secrets in logs, queue payloads, or ordinary endpoint list responses. Define a deterministic serialization and event envelope contract before shipping integrations.

## Security requirements

### Outbound request and SSRF defenses

- Parse destination URLs strictly; require HTTPS in production, and explicitly define any development-only exceptions. Reject userinfo and unsafe or unsupported URL forms and ports according to a documented policy.
- Resolve hostnames before connecting, validate all candidate IPv4 and IPv6 addresses against a comprehensive public-address policy, and block loopback, private, link-local, reserved, multicast, unspecified, metadata, IPv4-mapped IPv6, and other non-public destinations. The illustrative ranges in the original blueprint are a starting point, not an exhaustive denylist.
- Pin the validated address to the actual socket connection to prevent DNS rebinding while preserving the original hostname for the HTTP Host header, TLS SNI, and certificate verification. Do not allow a proxy, implicit second DNS resolution, connection reuse, or redirect to bypass the check. Validate IP literals too.
- Disable automatic redirects, enforce request and response limits, and apply timeouts. Use network-level egress controls as defense in depth, not as a substitute for application validation.

### Secrets and authentication

- Store only hashes of high-entropy tenant API keys. Design secure provisioning, rotation, revocation, and least-privilege access without exposing raw keys after issuance.
- Encrypt current and previous endpoint signing secrets at rest with AES-256-GCM using a master key from a secret manager or environment configuration. Use a fresh unique nonce per encryption, authenticate ciphertext and relevant context, and plan key rotation and recovery. Never roll custom cryptography.
- Scope every endpoint, event, delivery, replay, and attempt lookup to the authenticated tenant; UUID unpredictability alone is not authorization.

### API response headers

For browser-consumable API responses, apply `Cache-Control: no-store`, `Content-Security-Policy: frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, and `X-Frame-Options: DENY`. Set the correct `Content-Type` for the actual representation, rather than forcing JSON on HTML or empty responses. On HTTPS responses, send `Strict-Transport-Security` with an appropriate policy. Configure trusted proxies correctly when TLS terminates upstream; never trust forwarded headers from arbitrary clients. HSTS does not secure the first HTTP visit absent an existing policy or preloading.

### Deployment and isolation

- Run API and worker as separate processes and containers. Keep the worker on a network with public egress and only the necessary Redis/PostgreSQL access; Docker network membership alone does not prove access to internal services is blocked, so enforce and test egress rules.
- Use multi-stage container builds, non-root users, read-only root filesystems where feasible, dropped Linux capabilities, and `no-new-privileges`. Supply any required writable temporary directories explicitly.
- Keep secrets out of images and source control. Escape untrusted response text in structured logs, bound response snippets, and establish sensible log retention and access controls.

## Intended management API

All `/v1` operations require tenant authentication unless an explicit contract says otherwise. IDs must be tenant-scoped, and validation, pagination, error formats, authorization, and rate limits need documented contracts.

| Method | Route | Purpose |
| --- | --- | --- |
| POST | `/v1/endpoints` | Register a destination and subscriptions; return its plaintext signing secret once. |
| GET | `/v1/endpoints` | List tenant endpoints, subscription details, and health/status. |
| PATCH | `/v1/endpoints/:id` | Update URL or subscriptions; manually pause or resume where permitted. |
| POST | `/v1/endpoints/:id/rotate-secret` | Issue a new secret and begin the rotation grace period. |
| POST | `/v1/events` | Idempotently accept an event and create delivery work. |
| GET | `/v1/deliveries` | List and filter delivery states, with pagination. |
| GET | `/v1/deliveries/:id` | Inspect a delivery and its bounded attempt history. |
| POST | `/v1/deliveries/:id/replay` | Re-enqueue an eligible failed or dead-lettered delivery. |

Replay eligibility, behavior for paused or circuit-open endpoints, retry budget reset, authorization, concurrent replay handling, and history preservation must be defined explicitly. Replay must not create duplicate active executions or erase earlier attempts. Whether delivered events can be replayed is an open product decision.

## Observability and operations

Expose enough information to answer: Was the event accepted? Which endpoints matched? Is a delivery queued, waiting for retry, paused, delivered, or dead-lettered? How many attempts were made? What response or network error occurred? Is an endpoint circuit open?

Use structured logs, correlation identifiers, metrics, and tracing without exposing API keys, signing secrets, or unnecessary payload data. Useful measurements include acceptance and idempotency outcomes, queue/outbox lag, delivery latency, attempt outcomes, retries, dead-letter counts, circuit state, and worker health. Define retention and cleanup policies for events, attempts, delivery state, and queue records. Operational health endpoints should distinguish process liveness from dependency readiness when readiness checks are added.

## Validation and acceptance expectations

Before treating a feature as complete, test its public contract and failure modes. High-priority scenarios include tenant isolation; concurrent idempotency; transaction rollback and database/queue failure recovery; duplicate queue messages and worker crashes; signature verification against exact bytes and rotation; DNS rebinding and non-public address rejection; disabled redirects and bounded response reads; retry classification and jitter; circuit and pause behavior; replay races; and headers on normal and error responses. Include integration tests against real infrastructure where behavior depends on PostgreSQL, Redis, DNS, or HTTP networking.

## Open decisions and implementation sequence

The following are deliberately not settled by the initial vision: worker language and queue library; queue publication/outbox mechanics; API key provisioning; exact event envelope and stable identifier headers; retry and circuit recovery semantics; endpoint URL policy details; production deployment and trusted proxy configuration; retention; and operational SLAs. Document decisions and trade-offs as they are made.

A sensible incremental path is: (1) establish project configuration and security foundations; (2) add PostgreSQL schema/migrations and tenant authentication; (3) implement endpoints and transactional, idempotent event fan-out plus outbox; (4) choose and integrate the worker/queue; (5) implement secure signed delivery, retries and circuit handling; (6) add inspection and replay; and (7) harden container deployment, observability, and end-to-end failure testing. This is a guide, not a claim that any step has already been delivered.
