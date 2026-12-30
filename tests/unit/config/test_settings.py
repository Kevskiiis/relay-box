import base64
import json

import pytest
from pydantic import ValidationError
from pytest import MonkeyPatch

from relay_box.config.settings import (
    DeliveryPolicySettings,
    DispatcherSettings,
    RetentionSettings,
    SecretSettings,
    Settings,
    WorkerSettings,
)


def test_production_rejects_missing_dependencies(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setenv("RELAY_BOX_APP__ENV", "production")
    with pytest.raises(ValidationError, match="PostgreSQL DSN and Redis cluster nodes"):
        Settings()


def test_production_accepts_nested_environment_without_showing_credentials(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("RELAY_BOX_APP__ENV", "production")
    monkeypatch.setenv("RELAY_BOX_APP__ALLOWED_HOSTS", '["relay.example"]')
    monkeypatch.setenv(
        "RELAY_BOX_DATABASE__DSN", "postgresql://relay:test-secret@db/relay"
    )
    monkeypatch.setenv("RELAY_BOX_REDIS__CLUSTER_NODES", '["redis://redis-1:7001"]')
    settings = Settings()
    assert settings.database.dsn is not None
    assert "test-secret" not in repr(settings)
    assert settings.app.allowed_hosts == ("relay.example",)
    assert settings.app.serve_docs is False


def test_secret_settings_decode_and_reject_invalid_keys() -> None:
    key_b64 = base64.b64encode(b"k" * 32).decode("ascii")
    cursor_b64 = base64.b64encode(b"c" * 32).decode("ascii")
    settings = SecretSettings(
        keys_json=json.dumps({"v1": key_b64}),  # type: ignore[arg-type]
        active_key_id="v1",
        cursor_key=cursor_b64,  # type: ignore[arg-type]
    )
    assert settings.decode_keys() == {"v1": b"k" * 32}
    assert settings.decode_cursor_key() == b"c" * 32
    assert key_b64 not in repr(settings)

    with pytest.raises(ValidationError):
        SecretSettings(active_key_id="v1")
    with pytest.raises(ValidationError):
        SecretSettings(
            keys_json=json.dumps({"v1": base64.b64encode(b"short").decode("ascii")}),  # type: ignore[arg-type]
            active_key_id="v1",
        )


def test_delivery_dispatcher_and_worker_timing_bounds() -> None:
    with pytest.raises(ValidationError):
        DeliveryPolicySettings(retry_base_seconds=100, retry_max_seconds=10)
    with pytest.raises(ValidationError):
        DispatcherSettings(lease_seconds=10, shutdown_seconds=10)
    with pytest.raises(ValidationError):
        WorkerSettings(lease_seconds=30, max_lease_seconds=20)
    with pytest.raises(ValidationError):
        WorkerSettings(lease_seconds=30, lease_renew_seconds=30)


@pytest.mark.parametrize(
    "bad_origin",
    [
        "http://ui.example",
        "https://ui.example/path",
        "https://ui.example?q=1",
        "https://ui.example#frag",
        "*",
    ],
)
def test_production_rejects_invalid_cors_origins(
    monkeypatch: MonkeyPatch, bad_origin: str
) -> None:
    monkeypatch.setenv("RELAY_BOX_APP__ENV", "production")
    monkeypatch.setenv("RELAY_BOX_APP__ALLOWED_HOSTS", '["relay.example"]')
    monkeypatch.setenv("RELAY_BOX_APP__CORS_ORIGINS", json.dumps([bad_origin]))
    monkeypatch.setenv(
        "RELAY_BOX_DATABASE__DSN", "postgresql://relay:test-secret@db/relay"
    )
    monkeypatch.setenv("RELAY_BOX_REDIS__CLUSTER_NODES", '["redis://redis-1:7001"]')
    with pytest.raises(ValidationError):
        Settings()


def test_production_accepts_exact_https_cors_origin(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("RELAY_BOX_APP__ENV", "production")
    monkeypatch.setenv("RELAY_BOX_APP__ALLOWED_HOSTS", '["relay.example"]')
    monkeypatch.setenv("RELAY_BOX_APP__CORS_ORIGINS", '["https://ui.example"]')
    monkeypatch.setenv(
        "RELAY_BOX_DATABASE__DSN", "postgresql://relay:test-secret@db/relay"
    )
    monkeypatch.setenv("RELAY_BOX_REDIS__CLUSTER_NODES", '["redis://redis-1:7001"]')
    assert Settings().app.cors_origins == ("https://ui.example",)


def test_retention_and_separate_rate_limit_redis_settings(
    monkeypatch: MonkeyPatch,
) -> None:
    defaults = RetentionSettings()
    assert defaults.stream_trim_enabled is False
    with pytest.raises(ValidationError):
        RetentionSettings(outbox_published_retention_days=0)
    with pytest.raises(ValidationError):
        RetentionSettings(stream_max_len=10)

    monkeypatch.setenv("RELAY_BOX_APP__ENV", "production")
    monkeypatch.setenv("RELAY_BOX_APP__ALLOWED_HOSTS", '["relay.example"]')
    monkeypatch.setenv(
        "RELAY_BOX_DATABASE__DSN", "postgresql://relay:test-secret@db/relay"
    )
    monkeypatch.setenv("RELAY_BOX_REDIS__CLUSTER_NODES", '["redis://queue-1:7001"]')
    monkeypatch.setenv(
        "RELAY_BOX_RATE_LIMIT_REDIS__CLUSTER_NODES", '["redis://limit-1:7001"]'
    )
    monkeypatch.setenv("RELAY_BOX_RATE_LIMIT_REDIS__REMAP_HOST", "127.0.0.1")
    with pytest.raises(ValidationError, match="remapping"):
        Settings()

    monkeypatch.delenv("RELAY_BOX_RATE_LIMIT_REDIS__REMAP_HOST")
    parsed = Settings()
    assert parsed.rate_limit_redis is not None
    assert parsed.rate_limit_redis.cluster_nodes[0].get_secret_value().host == "limit-1"
