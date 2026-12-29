# Local Redis Cluster and PostgreSQL

From the repository root with Docker Compose:

```sh
docker compose -f dev/docker-compose.yml up -d
docker compose -f dev/docker-compose.yml wait redis-cluster-init
docker compose -f dev/docker-compose.yml exec redis-1 redis-cli -p 7001 cluster info
docker compose -f dev/docker-compose.yml exec postgres pg_isready -U relay_box -d relay_box
docker compose -f dev/docker-compose.yml ps -a
```

Redis should report `cluster_state:ok` with one primary and one replica
and all 16,384 slots covered. PostgreSQL's Compose health check performs an
authenticated `SELECT 1` over TCP.

All published ports bind only to host loopback. Redis Cluster clients need
access to the advertised bridge addresses: run them on the Redis network
(seeds `redis-1:7001` and `redis-2:7002`) or configure client address
remapping to loopback, preserving each Redis port. Cluster bus ports are not
published. Stable Redis peer addresses use the subnet
`172.30.70.0/24`; set `RELAY_BOX_DEV_REDIS_NETWORK_PREFIX` to a free
three-octet prefix before first startup if it conflicts.

The local PostgreSQL database and user are both `relay_box`, with password
`relay-box-dev` and localhost port `5432` by default. Override with
`RELAY_BOX_DEV_POSTGRES_PASSWORD` and `RELAY_BOX_DEV_POSTGRES_PORT` before
first startup as needed. This stack and its credentials are development-only.

`docker compose -f dev/docker-compose.yml down` stops the stack and preserves
data. Add `--volumes` only to intentionally delete all local database and
Redis data. The Redis initializer reuses an existing healthy cluster and
will not automatically reset partial or broken cluster state.
