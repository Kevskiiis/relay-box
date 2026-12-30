"""Ensure live v1 OpenAPI schema stays aligned with committed snapshot."""

import json
from pathlib import Path

from relay_box.apps.api import create_app


def test_openapi_matches_committed_v1_snapshot() -> None:
    snapshot_path = Path(__file__).resolve().parents[3] / "docs" / "openapi-v1.json"
    expected = json.loads(snapshot_path.read_text(encoding="utf-8"))
    actual = create_app(docs_enabled=True).openapi()
    assert actual == expected
