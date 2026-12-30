import asyncio
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

from relay_box.modules.dispatcher import (
    PostgresOutbox,
    Publication,
    compute_publish_backoff_seconds,
)


class FakeCursor:
    def __init__(
        self, rows: list[tuple[Any, ...]] | None = None, rowcount: int = 0
    ) -> None:
        self._rows = rows or []
        self.rowcount = rowcount

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None


class ScriptedDB:
    def __init__(self, responses: list[FakeCursor]) -> None:
        self.responses = list(responses)
        self.queries: list[tuple[str, Any]] = []

    @asynccontextmanager
    async def transaction(self) -> Any:
        yield self

    async def execute(self, sql: str, params: Any = None) -> FakeCursor:
        self.queries.append((sql, params))
        return self.responses.pop(0) if self.responses else FakeCursor()


def test_claim_closes_superseded_and_leases_eligible() -> None:
    eligible_id, stale_id = uuid4(), uuid4()
    db = ScriptedDB(
        [
            FakeCursor(
                rows=[
                    (uuid4(), eligible_id, 1),
                    (uuid4(), stale_id, 1),
                ]
            ),
            FakeCursor(),  # lease update for eligible
            FakeCursor(),  # close update for superseded
        ]
    )

    async def checker(_conn: Any, _cands: Any, _due: bool) -> set[tuple[Any, int]]:
        return {(eligible_id, 1)}

    outbox = PostgresOutbox(db, eligibility_checker=checker)  # type: ignore[arg-type]
    publications = asyncio.run(outbox.claim(10))
    assert len(publications) == 1
    assert publications[0].delivery_id == eligible_id
    assert any("superseded" in sql for sql, _ in db.queries)


def test_failed_reschedules_with_bounded_backoff_and_reconcile_counts() -> None:
    delay = compute_publish_backoff_seconds(3, 5.0, 300.0)
    assert 10.0 <= delay <= 20.0

    pub = Publication(uuid4(), 1, uuid4())
    db = ScriptedDB([FakeCursor(rows=[(1,)]), FakeCursor()])
    outbox = PostgresOutbox(db)  # type: ignore[arg-type]
    asyncio.run(outbox.failed(pub, error_code="ConnectionError"))
    update_params = db.queries[1][1]
    assert update_params[0] == 2  # publish_attempts incremented
    assert update_params[1] == "ConnectionError"

    rec_db = ScriptedDB(
        [
            FakeCursor(rowcount=2),  # expired publish claims released
            FakeCursor(rows=[(uuid4(), uuid4(), 1)]),  # lost published entry
            FakeCursor(),  # reset published_at = NULL
        ]
    )
    recovered = asyncio.run(PostgresOutbox(rec_db).reconcile(limit=50))  # type: ignore[arg-type]
    assert recovered == 3


def test_prune_published_skips_active_deliveries_and_deletes_terminal() -> None:
    active_delivery, terminal_delivery = uuid4(), uuid4()
    active_outbox, terminal_outbox = uuid4(), uuid4()
    db = ScriptedDB(
        [
            FakeCursor(
                rows=[
                    (active_outbox, active_delivery, 1),
                    (terminal_outbox, terminal_delivery, 1),
                ]
            ),
            FakeCursor(rowcount=1),
        ]
    )

    async def checker(_conn: Any, _cands: Any, _due: bool) -> set[tuple[Any, int]]:
        return {(active_delivery, 1)}

    deleted = asyncio.run(
        PostgresOutbox(db, eligibility_checker=checker).prune_published(  # type: ignore[arg-type]
            older_than_days=14, limit=100
        )
    )
    assert deleted == 1
    assert db.queries[1][1] == ([terminal_outbox],)
