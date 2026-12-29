"""Static verification of the Alembic revision graph without a database."""

from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory


def test_alembic_has_single_head_dropping_legacy_work() -> None:
    root = Path(__file__).resolve().parents[3]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option(
        "script_location", str(root / "src" / "relay_box" / "migrations")
    )
    script = ScriptDirectory.from_config(config)
    assert script.get_heads() == ["0007_drop_legacy_work"]
    revisions = [rev.revision for rev in script.walk_revisions()]
    assert len(revisions) == len(set(revisions))
    assert "0001_work_intent" in revisions
    assert "0006_sprint1_hardening" in revisions
