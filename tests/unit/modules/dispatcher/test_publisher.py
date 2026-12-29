import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from relay_box.modules.dispatcher import Publication, Publisher


def test_publish_confirms_before_marking_and_reschedules_failure() -> None:
    async def check() -> None:
        first = Publication(uuid4(), 1, uuid4())
        second = Publication(uuid4(), 1, uuid4())
        store = AsyncMock()
        stream = AsyncMock()
        store.claim.return_value = [first, second]
        stream.publish.side_effect = ["1-0", ConnectionError("boom")]
        assert await Publisher(store, stream, concurrency=2).run_once() == 2
        store.published.assert_awaited_once_with(first)
        store.failed.assert_awaited_once_with(second, error_code="ConnectionError")

    asyncio.run(check())


def test_publisher_rejects_invalid_bounds() -> None:
    with pytest.raises(ValueError):
        Publisher(AsyncMock(), AsyncMock(), batch_size=0)
    with pytest.raises(ValueError):
        Publisher(AsyncMock(), AsyncMock(), concurrency=0)
