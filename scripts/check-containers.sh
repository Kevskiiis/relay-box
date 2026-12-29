#!/bin/sh
set -eu

project=relay-box-dev
image=relay-box:test
api_name=relay-box-api-test
publisher_name=relay-box-publisher-test
worker_name=relay-box-worker-test

docker build -t "$image" .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges \
  "$image" python -c 'import os; assert os.getuid() != 0; assert not os.access("/app", os.W_OK)'

api=$(docker run -d --name "$api_name" --network "${project}_default" \
  --read-only --cap-drop ALL --security-opt no-new-privileges "$image")
trap 'docker rm -f "$api" >/dev/null' EXIT
timeout 30 sh -c 'until docker exec "$1" python -c "from urllib.request import urlopen; assert urlopen(\"http://127.0.0.1:8000/healthz\", timeout=2).status == 200"; do sleep 1; done' sh "$api"

publisher=$(docker run -d --name "$publisher_name" --network "${project}_default" \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -e RELAY_BOX_DATABASE__DSN=postgresql://relay_box:relay-box-dev@postgres:5432/relay_box \
  -e 'RELAY_BOX_REDIS__CLUSTER_NODES=["redis://redis-1:7001"]' \
  -e RELAY_BOX_DISPATCHER__METRICS_LOOPBACK_PORT=9102 \
  "$image" relay-publisher)
trap 'docker rm -f "$api" "$publisher" >/dev/null' EXIT
timeout 30 sh -c 'until docker exec "$1" python -c "from urllib.request import urlopen; assert b\"relay_publisher_ready 1.0\" in urlopen(\"http://127.0.0.1:9102/metrics\", timeout=2).read()"; do sleep 1; done' sh "$publisher"

worker=$(docker run -d --name "$worker_name" --network "${project}_default" \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -e RELAY_BOX_DATABASE__DSN=postgresql://relay_box:relay-box-dev@postgres:5432/relay_box \
  -e 'RELAY_BOX_REDIS__CLUSTER_NODES=["redis://redis-1:7001"]' \
  -e RELAY_BOX_WORKER__METRICS_LOOPBACK_PORT=9101 \
  -e 'RELAY_BOX_SECRETS__KEYS_JSON={"v1":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}' \
  -e RELAY_BOX_SECRETS__ACTIVE_KEY_ID=v1 \
  "$image" relay-worker)
trap 'docker rm -f "$api" "$publisher" "$worker" >/dev/null' EXIT
timeout 30 sh -c 'until docker exec "$1" python -c "from urllib.request import urlopen; assert b\"relay_worker_ready 1.0\" in urlopen(\"http://127.0.0.1:9101/metrics\", timeout=2).read()"; do sleep 1; done' sh "$worker"

docker stop -t 20 "$worker" "$publisher" "$api"
test "$(docker inspect --format '{{.State.ExitCode}}' "$worker")" = 0
test "$(docker inspect --format '{{.State.ExitCode}}' "$publisher")" = 0
test "$(docker inspect --format '{{.State.ExitCode}}' "$api")" = 0
