# Queue and Operational Semantics (Sprint 1 — S1.1)

## Queue technology decision

Relay Box uses **Redis Streams with Consumer Groups** on Redis Cluster via the
pinned `redis>=8.2.1` async cluster client (`redis.asyncio.cluster.RedisCluster`).

### Why Redis Streams (and not BullMQ or a trimmed hint list)

- **Native Python runtime:** No Node/TypeScript runtime dependency and no
  unverified BullMQ wire-protocol compatibility assumptions.
- **Single-slot cluster safety:** The stream key `relay-box:{deliveries}:jobs`
  uses a Redis Cluster hash tag so `XGROUP CREATE`, `XADD`, `XREADGROUP`,
  `XAUTOCLAIM`, `XPENDING`, and `XACK` execute against a single hash slot
  without multi-key Lua scripts or cross-slot assumptions.
- **Persistent consumer group:** Consumer group `relay-box-delivery-workers-v1`
  tracks per-message delivery and unacknowledged entries (PEL) independently of
  individual consumer lifespans.
- **Legacy wake-up list:** The legacy `relay-box:{foundation}:wake` list is
  used solely by the deprecated development-only synthetic drain (`src.worker`)
  and is **never** used as the webhook delivery queue.

## Versioned job schema

Each stream entry contains strictly three string fields and never carries API
keys, signing secrets, URLs, or event payloads:

| Field | Format | Description |
| --- | --- | --- |
| `v` | `"1"` | Envelope schema version |
| `delivery_id` | UUID string | Stable delivery identifier |
| `generation` | Positive integer string | Unique execution generation (`(delivery_id, generation)` is globally unique in `delivery_outbox`) |

Unsupported schema versions or malformed payloads raise `InvalidMessage` on
single-message reads and are isolated by `read_batch()` / `reclaim_batch()` in
the consumer loop, which emits a `queue_invalid_message` structured error log
and increments `relay_queue_invalid_messages` visibly without silently
discarding or acknowledging the entry.

## Operational and reliability semantics

- **PostgreSQL owns durability:** Every event, planned delivery, and outbox
  entry (`delivery_outbox`) is committed in a single PostgreSQL transaction
  before the API returns `202`.
- **`202` during Redis queue outage:** When PostgreSQL, admission controls, and
  any required rate limiter are healthy, durable event acceptance continues and
  returns `202`. The outbox publisher retains unpublished rows and retries with
  jittered exponential backoff once the Redis queue recovers. If a *required*
  rate limiter fails (even on a shared Redis cluster), the API fails closed
  with `503`.
- **Delayed execution:** Retry scheduling is persisted in
  `deliveries.next_attempt_at` and `delivery_outbox.available_at`. The publisher
  only claims rows where `available_at <= now()`. If a duplicate or early job
  arrives before `next_attempt_at`, the worker reschedules the outbox entry to
  `available_at` and acknowledges without spending an attempt.
- **Dead consumer reclamation:** Consumers reclaim idle entries from the PEL via
  `XAUTOCLAIM` after `lease_seconds * 1000` milliseconds. PostgreSQL row-level
  fencing (`claim_token`, `claim_expires_at`, `generation`) prevents duplicate
  concurrent sends even when Redis redelivers a message.
- **At-least-once delivery:** A receiver can observe a webhook request even if
  the worker crashes after sending and before committing the outcome. Consumers
  must deduplicate using the stable `X-Webhook-Delivery` header.
- **Reconciliation & failover recovery:**
  - Redis persistence (AOF `appendfsync everysec` + replication) and
    `maxmemory-policy noeviction` are required operational settings for queue
    data. Separate queue Redis capacity from rate-limit data when scaling.
  - Because Redis replication is asynchronous, a failover or full queue wipe
    can lose acknowledged `XADD` writes. The publisher's bounded reconciler
    (`reconcile_after_seconds=300`, `reconcile_cooldown_seconds=60`,
    `reconcile_batch_size=100`) recovers both expired unpublished publish claims
    and previously published deliveries that remain due and unclaimed.
  - Terminal (`delivered`, `dead_letter`), paused, circuit-open, and superseded
    (`destination_changed`) deliveries are never re-enqueued or re-sent.
- **Message retention & capacity:** Unbounded growth is prevented operationally
  by monitoring `relay_queue_pending`, `relay_outbox_pending`,
  `relay_outbox_oldest_age_seconds`, and Redis memory alarms. Trim stream
  entries only after confirming zero pending entries older than the trim ID and
  proving reconciliation recovery in staging.
- **Initial workload envelope & defaults:**
  - Max event request body: `256 KiB`
  - Max subscriptions per endpoint: `100`
  - Default tenant backlog limit: `10,000` active (`pending`/`retrying`) deliveries
  - Publisher batch/concurrency: `16` / `8`, lease `30s`
  - Worker batch/concurrency: `16` / `8`, lease `60s` (renewable up to `300s`),
    per-tenant concurrency `4`, per-destination concurrency `2`
  - Delivery retry policy: up to `5` attempts per generation, exponential
    backoff `2s`–`3600s` with `[0.5, 1.0]` jitter
  - Circuit breaker: opens after `5` consecutive retryable failures, `300s`
    cooldown before half-open probe
