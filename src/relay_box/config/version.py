"""Load the application version from source or installed metadata."""

from importlib.metadata import version
from pathlib import Path


def _load_version() -> str:
    root = Path(__file__).resolve().parents[3]
    if (root / "pyproject.toml").is_file():
        return (root / "VERSION").read_text(encoding="utf-8").strip()
    return version("relay-box")


APP_VERSION = _load_version()
