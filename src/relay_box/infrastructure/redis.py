"""Configured async Redis Cluster client for rate limiting and Streams queueing."""

from typing import cast

from redis.asyncio.cluster import ClusterNode, RedisCluster
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisClusterException, RedisError

from relay_box.config.settings import RedisSettings

CLUSTER_FAILURES = (RedisError, RedisClusterException, OSError, TimeoutError)

_LIMIT_SCRIPT = """
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return {n, redis.call('PTTL', KEYS[1])}
"""


class Cluster:
    def __init__(self, config: RedisSettings) -> None:
        seeds = [node.get_secret_value() for node in config.cluster_nodes]
        if not seeds:
            raise ValueError("Redis Cluster seeds are required")
        remap_host = config.remap_host

        def remap(address: tuple[str, int]) -> tuple[str, int]:
            return (remap_host, address[1]) if remap_host else address

        self.client = RedisCluster(
            startup_nodes=[
                ClusterNode(seed.host or "", seed.port or 6379) for seed in seeds
            ],
            password=config.password.get_secret_value() if config.password else None,
            ssl=seeds[0].scheme == "rediss",
            ssl_check_hostname=True,
            socket_connect_timeout=config.connect_timeout_seconds,
            socket_timeout=config.socket_timeout_seconds,
            max_connections=32,
            decode_responses=True,
            address_remap=remap if remap_host else None,
            retry=Retry(NoBackoff(), 0),
        )

    async def close(self) -> None:
        await self.client.aclose()

    async def ping(self) -> None:
        await self.client.ping(target_nodes=RedisCluster.PRIMARIES)

    async def take(self, subject: str, seconds: int) -> tuple[int, int]:
        key = f"relay-box:{{{subject}}}:limit"
        count, ttl = cast(
            "list[int]", await self.client.eval(_LIMIT_SCRIPT, 1, key, seconds * 1000)
        )
        return count, max(1, (ttl + 999) // 1000)
