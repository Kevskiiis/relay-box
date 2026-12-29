#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
    echo "Expected primary and replica Redis addresses (host:port)." >&2
    exit 2
fi

primary=$1
replica=$2

redis_command() {
    address=$1
    shift
    timeout 5 redis-cli --raw -h "${address%:*}" -p "${address##*:}" "$@" | tr -d '\r'
}

primary_info=$(redis_command "$primary" cluster info)
replica_info=$(redis_command "$replica" cluster info)

if printf '%s\n' "$primary_info" | grep -qx 'cluster_known_nodes:1' &&
   printf '%s\n' "$primary_info" | grep -qx 'cluster_slots_assigned:0' &&
   printf '%s\n' "$replica_info" | grep -qx 'cluster_known_nodes:1' &&
   printf '%s\n' "$replica_info" | grep -qx 'cluster_slots_assigned:0'; then
    primary_id=$(redis_command "$primary" cluster myid)
    redis_command "$primary" cluster addslotsrange 0 16383
    primary_ip=$(getent hosts "${primary%:*}" | awk '{print $1; exit}')
    redis_command "$replica" cluster meet "$primary_ip" "${primary##*:}"
    attempt=0
    until redis_command "$replica" cluster nodes | grep -q "^$primary_id "; do
        attempt=$((attempt + 1))
        if [ "$attempt" -ge 60 ]; then
            echo "Redis nodes did not discover each other." >&2
            exit 1
        fi
        sleep 1
    done
    redis_command "$replica" cluster replicate "$primary_id"
fi

attempt=0
while [ "$attempt" -lt 60 ]; do
    primary_info=$(redis_command "$primary" cluster info)
    replica_info=$(redis_command "$replica" cluster info)
    primary_role=$(redis_command "$primary" role | head -n 1)
    replica_role=$(redis_command "$replica" role | head -n 1)
    if printf '%s\n' "$primary_info" | grep -qx 'cluster_state:ok' &&
       printf '%s\n' "$replica_info" | grep -qx 'cluster_state:ok' &&
       printf '%s\n' "$primary_info" | grep -qx 'cluster_known_nodes:2' &&
       printf '%s\n' "$replica_info" | grep -qx 'cluster_known_nodes:2' &&
       { [ "$primary_role" = master ] && [ "$replica_role" = slave ] ||
         [ "$primary_role" = slave ] && [ "$replica_role" = master ]; }; then
        echo "Redis Cluster healthy: one primary, one replica, all slots covered."
        exit 0
    fi
    attempt=$((attempt + 1))
    sleep 1
done

echo "Redis Cluster did not become healthy. Existing state was not reset." >&2
exit 1
