"""Distributed admission control, independent of router implementation."""

import asyncio
from hashlib import sha256
from time import time

from redis.exceptions import RedisError

from relay_box.api.runtime import Runtime
from relay_box.infrastructure.redis import CLUSTER_FAILURES


def _policy_for_kind(runtime: Runtime, kind: str) -> tuple[int, int]:
    policy = runtime.settings.rate_limit
    if kind == "tenant":
        return policy.tenant_requests, policy.tenant_window_seconds
    if kind == "replay":
        return policy.replay_requests, policy.replay_window_seconds
    if kind == "rotate":
        return policy.rotate_requests, policy.rotate_window_seconds
    return policy.requests, policy.window_seconds


async def rate_limit(
    runtime: Runtime, kind: str, identity: str
) -> tuple[int | None, dict[str, str]]:
    if not runtime.enforce_limits:
        return None, {}
    policy = runtime.settings.rate_limit
    limit, window = _policy_for_kind(runtime, kind)
    try:
        limiter_backend = runtime.limiter_redis
        if limiter_backend is None:
            raise RedisError("no limiter backend")
        subject = sha256(identity.encode("utf-8")).hexdigest()
        async with asyncio.timeout(2):
            count, reset = await limiter_backend.take(f"{kind}:{subject}", window)
    except CLUSTER_FAILURES:
        runtime.telemetry.limiter.labels("error").inc()
        return (503 if policy.fail_closed else None), {}
    rejected = count > limit
    runtime.telemetry.limiter.labels("rejected" if rejected else "allowed").inc()
    headers = {
        "X-RateLimit-Limit": str(limit),
        "X-RateLimit-Remaining": str(max(0, limit - count)),
        "X-RateLimit-Reset": str(int(time()) + reset),
    }
    if rejected:
        headers["Retry-After"] = str(reset)
    return (429 if rejected else None), headers
