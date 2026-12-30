"""Typed startup configuration shared by process entrypoints."""

import base64
import json
from ipaddress import ip_network
from typing import Annotated, Literal, Self
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    PositiveFloat,
    PositiveInt,
    PostgresDsn,
    RedisDsn,
    Secret,
    SecretStr,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict


class ConfigGroup(BaseModel):
    model_config = ConfigDict(
        extra="forbid", hide_input_in_errors=True, allow_inf_nan=False
    )


class AppSettings(ConfigGroup):
    env: Literal["development", "test", "production"] = "development"
    debug: bool = False
    docs_enabled: bool | None = None
    allowed_hosts: Annotated[tuple[str, ...], Field(min_length=1)] = (
        "localhost",
        "127.0.0.1",
        "[::1]",
    )
    cors_origins: tuple[str, ...] = ()

    @property
    def serve_docs(self) -> bool:
        if self.docs_enabled is not None:
            return self.docs_enabled
        return self.env != "production"


class DatabaseSettings(ConfigGroup):
    dsn: Secret[PostgresDsn] | None = None
    migration_dsn: Secret[PostgresDsn] | None = None
    pool_min_size: PositiveInt = 1
    pool_max_size: PositiveInt = 10
    statement_timeout_seconds: PositiveFloat = 5
    acquire_timeout_seconds: PositiveFloat = 2
    connect_timeout_seconds: PositiveInt = 3
    lock_timeout_seconds: PositiveFloat = 2

    @model_validator(mode="after")
    def validate_pool_sizes(self) -> Self:
        if self.pool_min_size > self.pool_max_size:
            raise ValueError("database pool_min_size must not exceed pool_max_size")
        return self


class MigrationSettings(BaseSettings):
    """A migration job needs no Redis credentials or API ingress configuration."""

    model_config = SettingsConfigDict(
        env_prefix="RELAY_BOX_", env_nested_delimiter="__", hide_input_in_errors=True
    )

    app: AppSettings = Field(default_factory=AppSettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)


class RedisSettings(ConfigGroup):
    cluster_nodes: tuple[Secret[RedisDsn], ...] = ()
    password: SecretStr | None = None
    connect_timeout_seconds: PositiveFloat = 1
    socket_timeout_seconds: PositiveFloat = 1
    remap_host: Literal["127.0.0.1"] | None = None

    @model_validator(mode="after")
    def validate_seeds(self) -> Self:
        seeds = [node.get_secret_value() for node in self.cluster_nodes]
        if any(
            not seed.host
            or seed.path not in (None, "", "/", "/0")
            or seed.query
            or seed.fragment
            or seed.username
            or seed.password
            for seed in seeds
        ):
            raise ValueError(
                "Redis seeds must name cluster nodes; configure passwords separately"
            )
        if len({seed.scheme for seed in seeds}) > 1:
            raise ValueError("Redis seeds must consistently use redis or rediss")
        return self


class RateLimitSettings(ConfigGroup):
    enabled: bool = True
    fail_closed: bool = True
    requests: PositiveInt = 100
    window_seconds: PositiveInt = 60
    tenant_requests: PositiveInt = 1000
    tenant_window_seconds: PositiveInt = 60
    replay_requests: PositiveInt = 30
    replay_window_seconds: PositiveInt = 60
    rotate_requests: PositiveInt = 10
    rotate_window_seconds: PositiveInt = 60


class SecretSettings(ConfigGroup):
    """Master encryption keys for endpoint signing secrets and cursor HMAC signing."""

    keys_json: SecretStr | None = None
    active_key_id: str | None = None
    cursor_key: SecretStr | None = None

    @model_validator(mode="after")
    def validate_keys(self) -> Self:
        if (self.keys_json is None) != (self.active_key_id is None):
            raise ValueError("secret keys_json and active_key_id must be set together")
        if self.keys_json is not None and self.active_key_id is not None:
            parsed = self.decode_keys()
            if self.active_key_id not in parsed:
                raise ValueError("active_key_id must exist in keys_json")
        if self.cursor_key is not None:
            self.decode_cursor_key()
        return self

    def decode_keys(self) -> dict[str, bytes]:
        if self.keys_json is None:
            raise ValueError("secret keys are not configured")
        try:
            raw = json.loads(self.keys_json.get_secret_value())
        except ValueError as exc:
            raise ValueError("invalid secret keys JSON") from exc
        if not isinstance(raw, dict) or not raw:
            raise ValueError("secret keys JSON must be a non-empty object")
        decoded: dict[str, bytes] = {}
        for key_id, encoded in raw.items():
            if (
                not isinstance(key_id, str)
                or not key_id
                or not isinstance(encoded, str)
            ):
                raise ValueError("secret key entries must map strings to strings")
            try:
                value = base64.b64decode(encoded, validate=True)
            except ValueError as exc:
                raise ValueError("secret key material must be valid base64") from exc
            if len(value) != 32:
                raise ValueError("each secret encryption key must be exactly 32 bytes")
            decoded[key_id] = value
        return decoded

    def decode_cursor_key(self) -> bytes:
        if self.cursor_key is None:
            raise ValueError("cursor key is not configured")
        try:
            value = base64.b64decode(self.cursor_key.get_secret_value(), validate=True)
        except ValueError as exc:
            raise ValueError("cursor key must be valid base64") from exc
        if len(value) < 32:
            raise ValueError("cursor key must be at least 32 bytes")
        return value


class DeliveryPolicySettings(ConfigGroup):
    event_backlog_limit: PositiveInt = 10000
    max_attempts: PositiveInt = 5
    retry_base_seconds: PositiveFloat = 2.0
    retry_max_seconds: PositiveFloat = 3600.0
    circuit_failure_threshold: PositiveInt = 5
    circuit_cooldown_seconds: PositiveInt = 300
    url_change_settle_batch_size: Annotated[int, Field(ge=1, le=500)] = 100

    @model_validator(mode="after")
    def validate_backoff(self) -> Self:
        if self.retry_base_seconds > self.retry_max_seconds:
            raise ValueError("retry_base_seconds must not exceed retry_max_seconds")
        return self


class DispatcherSettings(ConfigGroup):
    batch_size: Annotated[int, Field(ge=1, le=100)] = 16
    concurrency: Annotated[int, Field(ge=1, le=64)] = 8
    lease_seconds: PositiveInt = 30
    poll_seconds: PositiveFloat = 1.0
    retry_base_seconds: PositiveFloat = 5.0
    retry_max_seconds: PositiveFloat = 300.0
    reconcile_after_seconds: PositiveInt = 300
    reconcile_cooldown_seconds: PositiveInt = 60
    reconcile_batch_size: Annotated[int, Field(ge=1, le=500)] = 100
    secret_purge_batch_size: Annotated[int, Field(ge=1, le=500)] = 100
    shutdown_seconds: PositiveFloat = 15.0
    metrics_loopback_port: Annotated[int, Field(ge=1024, le=65535)] | None = None

    @model_validator(mode="after")
    def validate_timing(self) -> Self:
        if self.shutdown_seconds >= self.lease_seconds:
            raise ValueError("dispatcher drain deadline must be shorter than its lease")
        if self.retry_base_seconds > self.retry_max_seconds:
            raise ValueError(
                "dispatcher retry_base_seconds must not exceed retry_max_seconds"
            )
        return self


class SecuritySettings(ConfigGroup):
    max_request_body_bytes: PositiveInt = 256 * 1024
    trusted_proxies: tuple[str, ...] = ()
    body_read_timeout_seconds: PositiveFloat = 10

    @field_validator("trusted_proxies")
    @classmethod
    def validate_proxies(cls, hosts: tuple[str, ...]) -> tuple[str, ...]:
        for host in hosts:
            if ip_network(host, strict=True).prefixlen == 0:
                raise ValueError("proxy configuration cannot trust all addresses")
        return hosts


class ObservabilitySettings(ConfigGroup):
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    otlp_endpoint: HttpUrl | None = None
    metrics_token: Annotated[SecretStr, Field(min_length=24, max_length=256)] | None = (
        None
    )


class WorkerSettings(ConfigGroup):
    poll_seconds: PositiveFloat = 1
    lease_seconds: PositiveInt = 60
    max_lease_seconds: PositiveInt = 300
    lease_renew_seconds: PositiveFloat = 20
    concurrency: Annotated[int, Field(ge=1, le=128)] = 8
    per_tenant_concurrency: Annotated[int, Field(ge=1, le=64)] = 4
    per_destination_concurrency: Annotated[int, Field(ge=1, le=32)] = 2
    batch_size: Annotated[int, Field(ge=1, le=100)] = 16
    shutdown_seconds: PositiveFloat = 15
    metrics_loopback_port: Annotated[int, Field(ge=1024, le=65535)] | None = None

    @model_validator(mode="after")
    def validate_timing(self) -> Self:
        if self.shutdown_seconds >= self.lease_seconds:
            raise ValueError("worker drain deadline must be shorter than its lease")
        if self.max_lease_seconds < self.lease_seconds:
            raise ValueError("worker max_lease_seconds must be at least lease_seconds")
        if self.lease_renew_seconds >= self.lease_seconds:
            raise ValueError(
                "worker lease_renew_seconds must be shorter than lease_seconds"
            )
        return self


class RetentionSettings(ConfigGroup):
    """Bounded maintenance retention settings; stream trimming is opt-in."""

    delivered_retention_days: PositiveInt = 30
    dead_letter_retention_days: PositiveInt = 90
    outbox_published_retention_days: PositiveInt = 14
    cleanup_batch_size: Annotated[int, Field(ge=1, le=5000)] = 500
    stream_trim_enabled: bool = False
    stream_max_len: Annotated[int, Field(ge=100, le=10_000_000)] = 100_000


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="RELAY_BOX_", env_nested_delimiter="__", hide_input_in_errors=True
    )

    app: AppSettings = Field(default_factory=AppSettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    rate_limit_redis: RedisSettings | None = None
    rate_limit: RateLimitSettings = Field(default_factory=RateLimitSettings)
    security: SecuritySettings = Field(default_factory=SecuritySettings)
    secrets: SecretSettings = Field(default_factory=SecretSettings)
    delivery: DeliveryPolicySettings = Field(default_factory=DeliveryPolicySettings)
    dispatcher: DispatcherSettings = Field(default_factory=DispatcherSettings)
    retention: RetentionSettings = Field(default_factory=RetentionSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)
    worker: WorkerSettings = Field(default_factory=WorkerSettings)

    @model_validator(mode="after")
    def validate_production(self) -> Self:
        if self.app.env != "production":
            return self
        if not self.database.dsn or not self.redis.cluster_nodes:
            raise ValueError(
                "production requires a PostgreSQL DSN and Redis cluster nodes"
            )
        if self.redis.remap_host or (
            self.rate_limit_redis is not None and self.rate_limit_redis.remap_host
        ):
            raise ValueError("production forbids Redis remapping")
        if (
            self.app.debug
            or not self.rate_limit.enabled
            or not self.rate_limit.fail_closed
        ):
            raise ValueError(
                "production requires debug off and fail-closed rate limiting"
            )
        if (
            "*" in self.app.cors_origins
            or "*" in self.app.allowed_hosts
            or "allowed_hosts" not in self.app.model_fields_set
            or "*" in self.security.trusted_proxies
        ):
            raise ValueError(
                "production requires explicit hosts and no unrestricted wildcards"
            )
        for origin in self.app.cors_origins:
            parsed = urlsplit(origin)
            if (
                parsed.scheme != "https"
                or not parsed.netloc
                or parsed.path
                or parsed.query
                or parsed.fragment
                or any(char.isspace() for char in origin)
            ):
                raise ValueError(
                    "production CORS origins must be exact https:// origins"
                )
        return self


class WorkerRuntimeSettings(Settings):
    @model_validator(mode="after")
    def validate_production(self) -> Self:
        if self.app.env == "production":
            if self.database.dsn is None:
                raise ValueError("production worker requires a PostgreSQL DSN")
            if self.redis.remap_host or self.app.debug:
                raise ValueError("production worker forbids Redis remapping and debug")
        return self
