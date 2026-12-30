"""SQL persistence for the durable delivery_outbox table."""

import random
from collections.abc import Sequence
from datetime import datetime
from uuid import UUID, uuid4

from psycopg import AsyncConnection

from relay_box.infrastructure.database import Database, Row
from relay_box.modules.dispatcher.schemas import (
    EligibilityChecker,
    OutboxBacklogStats,
    Publication,
)


async def enqueue_outbox_intent(
    connection: AsyncConnection[Row],
    tenant_id: str | UUID,
    delivery_id: str | UUID,
    generation: int,
    *,
    available_at: datetime | None = None,
) -> UUID:
    """Append one durable outbox entry inside the caller's PostgreSQL transaction."""
    if generation < 1:
        raise ValueError("generation must be positive")
    outbox_id = uuid4()
    if available_at is None:
        await connection.execute(
            """
            INSERT INTO delivery_outbox (id, tenant_id, delivery_id, generation)
            VALUES (%s, %s, %s, %s)
            """,
            (outbox_id, tenant_id, delivery_id, generation),
        )
    else:
        await connection.execute(
            """
            INSERT INTO delivery_outbox (id, tenant_id, delivery_id, generation, available_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (outbox_id, tenant_id, delivery_id, generation, available_at),
        )
    return outbox_id


async def reschedule_outbox_entry(
    connection: AsyncConnection[Row],
    tenant_id: str | UUID,
    delivery_id: str | UUID,
    generation: int,
    *,
    delay_seconds: float,
) -> None:
    """Release a deferred outbox entry back to unpublished with a bounded delay."""
    if delay_seconds < 0:
        raise ValueError("delay_seconds must be non-negative")
    await connection.execute(
        """
        UPDATE delivery_outbox
        SET published_at = NULL,
            claim_token = NULL,
            claim_expires_at = NULL,
            available_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE tenant_id = %s AND delivery_id = %s AND generation = %s
        """,
        (delay_seconds, tenant_id, delivery_id, generation),
    )


async def release_outbox_entries(
    connection: AsyncConnection[Row],
    tenant_id: str | UUID,
    delivery_targets: Sequence[tuple[str | UUID, int]],
) -> int:
    """Mark unpublished and immediately available for resumed endpoint deliveries."""
    if not delivery_targets:
        return 0
    released = 0
    for delivery_id, generation in delivery_targets:
        cursor = await connection.execute(
            """
            UPDATE delivery_outbox
            SET published_at = NULL,
                claim_token = NULL,
                claim_expires_at = NULL,
                available_at = now(),
                updated_at = now()
            WHERE tenant_id = %s AND delivery_id = %s AND generation = %s
              AND published_at IS NOT NULL
            """,
            (tenant_id, delivery_id, generation),
        )
        released += cursor.rowcount
    return released


def compute_publish_backoff_seconds(
    next_attempt: int, base_seconds: float, max_seconds: float
) -> float:
    return random.uniform(0.5, 1.0) * min(
        max_seconds, base_seconds * (2 ** min(max(0, next_attempt - 1), 10))
    )


class PostgresOutbox:
    """Fenced SKIP LOCKED outbox leasing and bounded cooldown-gated reconciliation."""

    def __init__(
        self,
        database: Database,
        lease_seconds: int = 30,
        *,
        eligibility_checker: EligibilityChecker | None = None,
        retry_base_seconds: float = 5.0,
        retry_max_seconds: float = 300.0,
        reconcile_after_seconds: int = 300,
        reconcile_cooldown_seconds: int = 60,
    ) -> None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be positive")
        if retry_base_seconds <= 0 or retry_max_seconds < retry_base_seconds:
            raise ValueError("invalid outbox retry backoff bounds")
        self.database = database
        self.lease_seconds = lease_seconds
        self._eligibility_checker = eligibility_checker
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds
        self.reconcile_after_seconds = reconcile_after_seconds
        self.reconcile_cooldown_seconds = reconcile_cooldown_seconds

    async def claim(self, limit: int) -> list[Publication]:
        if not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        async with self.database.transaction() as connection:
            cursor = await connection.execute(
                """
                SELECT id, delivery_id, generation
                FROM delivery_outbox
                WHERE published_at IS NULL
                  AND available_at <= now()
                  AND (claim_expires_at IS NULL OR claim_expires_at <= now())
                ORDER BY available_at, id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (limit,),
            )
            rows = await cursor.fetchall()
            if not rows:
                return []
            candidates = [(row[1], int(row[2])) for row in rows]
            eligible = (
                await self._eligibility_checker(connection, candidates, False)
                if self._eligibility_checker is not None
                else set(candidates)
            )
            publications: list[Publication] = []
            for outbox_id, delivery_id, generation in rows:
                pair = (delivery_id, int(generation))
                if pair not in eligible:
                    await connection.execute(
                        """
                        UPDATE delivery_outbox
                        SET published_at = now(),
                            claim_token = NULL,
                            claim_expires_at = NULL,
                            last_error = 'superseded',
                            updated_at = now()
                        WHERE id = %s
                        """,
                        (outbox_id,),
                    )
                    continue
                token = uuid4()
                await connection.execute(
                    """
                    UPDATE delivery_outbox
                    SET claim_token = %s,
                        claim_expires_at = now() + make_interval(secs => %s),
                        updated_at = now()
                    WHERE id = %s
                    """,
                    (token, self.lease_seconds, outbox_id),
                )
                publications.append(Publication(delivery_id, int(generation), token))
            return publications

    async def published(self, publication: Publication) -> bool:
        async with self.database.transaction() as connection:
            cursor = await connection.execute(
                """
                UPDATE delivery_outbox
                SET published_at = now(),
                    claim_token = NULL,
                    claim_expires_at = NULL,
                    last_error = NULL,
                    updated_at = now()
                WHERE delivery_id = %s
                  AND generation = %s
                  AND claim_token = %s
                  AND claim_expires_at > now()
                RETURNING id
                """,
                (publication.delivery_id, publication.generation, publication.token),
            )
            return await cursor.fetchone() is not None

    async def failed(
        self, publication: Publication, *, error_code: str = "publish_failed"
    ) -> None:
        safe_code = error_code[:64]
        async with self.database.transaction() as connection:
            cursor = await connection.execute(
                """
                SELECT publish_attempts
                FROM delivery_outbox
                WHERE delivery_id = %s
                  AND generation = %s
                  AND claim_token = %s
                FOR UPDATE
                """,
                (publication.delivery_id, publication.generation, publication.token),
            )
            row = await cursor.fetchone()
            if row is None:
                return
            next_attempt = int(row[0]) + 1
            delay = compute_publish_backoff_seconds(
                next_attempt, self.retry_base_seconds, self.retry_max_seconds
            )
            await connection.execute(
                """
                UPDATE delivery_outbox
                SET claim_token = NULL,
                    claim_expires_at = NULL,
                    publish_attempts = %s,
                    last_error = %s,
                    available_at = now() + make_interval(secs => %s),
                    updated_at = now()
                WHERE delivery_id = %s
                  AND generation = %s
                  AND claim_token = %s
                """,
                (
                    next_attempt,
                    safe_code,
                    delay,
                    publication.delivery_id,
                    publication.generation,
                    publication.token,
                ),
            )

    async def reconcile(self, limit: int = 100) -> int:
        """Recover expired publish claims and lost Redis jobs in bounded batches."""
        if not 1 <= limit <= 500:
            raise ValueError("limit must be between 1 and 500")
        recovered = 0
        async with self.database.transaction() as connection:
            expired_cursor = await connection.execute(
                """
                UPDATE delivery_outbox
                SET claim_token = NULL,
                    claim_expires_at = NULL,
                    available_at = now(),
                    last_reconciled_at = now(),
                    reconcile_count = reconcile_count + 1,
                    updated_at = now()
                WHERE id IN (
                    SELECT id FROM delivery_outbox
                    WHERE published_at IS NULL
                      AND claim_expires_at IS NOT NULL
                      AND claim_expires_at <= now()
                    ORDER BY claim_expires_at, id
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                """,
                (limit,),
            )
            recovered += expired_cursor.rowcount

            cursor = await connection.execute(
                """
                SELECT id, delivery_id, generation
                FROM delivery_outbox
                WHERE published_at IS NOT NULL
                  AND published_at < now() - make_interval(secs => %s)
                  AND (
                      last_reconciled_at IS NULL
                      OR last_reconciled_at < now() - make_interval(secs => %s)
                  )
                ORDER BY published_at, id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (self.reconcile_after_seconds, self.reconcile_cooldown_seconds, limit),
            )
            rows = await cursor.fetchall()
            if rows:
                candidates = [(row[1], int(row[2])) for row in rows]
                eligible = (
                    await self._eligibility_checker(connection, candidates, True)
                    if self._eligibility_checker is not None
                    else set(candidates)
                )
                for outbox_id, delivery_id, generation in rows:
                    if (delivery_id, int(generation)) in eligible:
                        await connection.execute(
                            """
                            UPDATE delivery_outbox
                            SET published_at = NULL,
                                claim_token = NULL,
                                claim_expires_at = NULL,
                                available_at = now(),
                                last_reconciled_at = now(),
                                reconcile_count = reconcile_count + 1,
                                updated_at = now()
                            WHERE id = %s
                            """,
                            (outbox_id,),
                        )
                        recovered += 1
                    else:
                        await connection.execute(
                            """
                            UPDATE delivery_outbox
                            SET last_reconciled_at = now(),
                                updated_at = now()
                            WHERE id = %s
                            """,
                            (outbox_id,),
                        )
        return recovered

    async def prune_published(self, *, older_than_days: int, limit: int = 500) -> int:
        """Delete bounded expired published outbox rows whose deliveries are terminal.

        Uses eligibility_checker (when provided) so pending/retrying deliveries never
        lose their reconciliation record.
        """
        if older_than_days < 1 or not 1 <= limit <= 5000:
            raise ValueError("older_than_days must be >= 1 and limit within 1..5000")
        async with self.database.transaction() as connection:
            cursor = await connection.execute(
                """
                SELECT id, delivery_id, generation
                FROM delivery_outbox
                WHERE published_at IS NOT NULL
                  AND published_at < now() - make_interval(days => %s)
                ORDER BY published_at, id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (older_than_days, limit),
            )
            rows = await cursor.fetchall()
            if not rows:
                return 0
            candidates = [(row[1], int(row[2])) for row in rows]
            still_active = (
                await self._eligibility_checker(connection, candidates, False)
                if self._eligibility_checker is not None
                else set()
            )
            prunable_ids = [
                row[0] for row in rows if (row[1], int(row[2])) not in still_active
            ]
            if not prunable_ids:
                return 0
            deleted = await connection.execute(
                "DELETE FROM delivery_outbox WHERE id = ANY(%s::uuid[])",
                (prunable_ids,),
            )
            return deleted.rowcount

    async def backlog_stats(self) -> OutboxBacklogStats:
        async with self.database.transaction() as connection:
            cursor = await connection.execute(
                """
                SELECT
                    count(*),
                    COALESCE(
                        GREATEST(0, EXTRACT(EPOCH FROM (now() - min(available_at)))),
                        0
                    )
                FROM delivery_outbox
                WHERE published_at IS NULL
                  AND available_at <= now()
                """
            )
            row = await cursor.fetchone()
            if row is None:
                return OutboxBacklogStats(
                    pending_count=0, oldest_eligible_age_seconds=0.0
                )
            return OutboxBacklogStats(
                pending_count=int(row[0]),
                oldest_eligible_age_seconds=float(row[1]),
            )
