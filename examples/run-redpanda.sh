#!/usr/bin/env bash
# Start, check and stop a single-node Redpanda container for testing the exporter.
#
#   examples/run-redpanda.sh start     # start the container
#   examples/run-redpanda.sh check     # produce + consume with a group, count storage errors
#   examples/run-redpanda.sh stop      # remove the container
#
# Settings (environment variables):
#   REDPANDA_IMAGE   image to run (default: latest 26.2 release)
#   NAME             container name (default: rp-test)
#   KAFKA_PORT       host port for the Kafka API (default: 19092)
#   ADMIN_PORT       host port for the Admin API / public metrics (default: 19644)
#   DATA_DIR         optional host directory for the data dir (e.g. on btrfs/XFS);
#                    without it, data lives in the container's own filesystem
#   REDPANDA_FLAGS   extra `redpanda start` flags (default: --linux-aio-nowait=0, a
#                    workaround for ext4 on Linux 7.3.x, where O_DIRECT AIO reads with
#                    RWF_NOWAIT fail with EOPNOTSUPP; set REDPANDA_FLAGS= to test without)
#
# Host ports default to 19092/19644 so this can run next to a native Redpanda on
# 9092/9644. Per-partition consumer group metrics are enabled at first start, as the
# exporter's `metrics` source needs them.

set -euo pipefail

REDPANDA_IMAGE="${REDPANDA_IMAGE:-docker.redpanda.com/redpandadata/redpanda:v26.2.8}"
NAME="${NAME:-rp-test}"
KAFKA_PORT="${KAFKA_PORT:-19092}"
ADMIN_PORT="${ADMIN_PORT:-19644}"
DATA_DIR="${DATA_DIR:-}"
REDPANDA_FLAGS="${REDPANDA_FLAGS---linux-aio-nowait=0}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Containers started by this script carry this label; `stop` removes only those.
LABEL="timelag.example=run-redpanda"

exists() { docker container inspect "$NAME" >/dev/null 2>&1; }
ours() { [[ "$(docker container inspect -f '{{index .Config.Labels "timelag.example"}}' "$NAME" 2>/dev/null)" == "run-redpanda" ]]; }

start() {
  if exists; then
    echo "a container named $NAME already exists; not touching it." >&2
    echo "remove it yourself, or use another name: NAME=rp-test2 $0 start" >&2
    return 1
  fi
  local args=(
    -d --rm --name "$NAME" --label "$LABEL"
    -p "${KAFKA_PORT}:19092"
    -p "${ADMIN_PORT}:9644"
    -v "${SCRIPT_DIR}/redpanda.bootstrap.yaml:/etc/redpanda/.bootstrap.yaml:ro"
  )
  if [[ -n "$DATA_DIR" ]]; then
    mkdir -p "$DATA_DIR"
    chmod 777 "$DATA_DIR"   # the container runs as the `redpanda` user
    args+=(-v "${DATA_DIR}:/var/lib/redpanda/data")
  fi

  docker run "${args[@]}" "$REDPANDA_IMAGE" \
    redpanda start \
      --mode dev-container --smp 1 \
      --kafka-addr "internal://0.0.0.0:9092,external://0.0.0.0:19092" \
      --advertise-kafka-addr "internal://localhost:9092,external://localhost:${KAFKA_PORT}" \
      --default-log-level=info $REDPANDA_FLAGS >/dev/null

  for _ in $(seq 1 30); do
    if timeout 5 docker exec "$NAME" rpk cluster health --exit-when-healthy >/dev/null 2>&1; then
      echo "started $NAME ($REDPANDA_IMAGE)"
      echo "  Kafka API: localhost:${KAFKA_PORT}"
      echo "  metrics:   http://localhost:${ADMIN_PORT}/public_metrics"
      return 0
    fi
    sleep 1
  done
  echo "$NAME did not report healthy within 30 s; see: docker logs $NAME" >&2
  return 1
}

check() {
  if ! ours; then
    echo "$NAME was not started by this script (or isn't running); start it with: $0 start" >&2
    return 1
  fi
  # `rpk cluster health` can report healthy even when produce/consume don't work,
  # so do a real round trip.
  local topic="rp-check-$RANDOM" ok=1
  timeout 10 docker exec "$NAME" rpk topic create "$topic" -p 1 >/dev/null

  if echo hello | timeout 15 docker exec -i "$NAME" rpk topic produce "$topic" >/dev/null 2>&1; then
    echo "produce:            OK"
  else
    echo "produce:            FAILED (timed out or error)"; ok=0
  fi

  if timeout 15 docker exec "$NAME" rpk topic consume "$topic" -g "${topic}-group" -n 1 \
      -f '%v' >/dev/null 2>&1; then
    echo "consume with group: OK"
  else
    echo "consume with group: FAILED (timed out or error)"; ok=0
  fi

  local errors
  errors="$(docker logs "$NAME" 2>&1 | grep -c 'Operation not supported' || true)"
  echo "storage errors:     ${errors} ('Operation not supported' in docker logs)"
  [[ "$errors" -eq 0 ]] || ok=0

  timeout 10 docker exec "$NAME" rpk group delete "${topic}-group" >/dev/null 2>&1 || true
  timeout 10 docker exec "$NAME" rpk topic delete "$topic" >/dev/null 2>&1 || true

  if [[ "$ok" -eq 1 ]]; then echo "result:             container works"; else
    echo "result:             container is NOT working"; return 1; fi
}

stop() {
  if ! exists; then
    echo "$NAME is not running"
  elif ours; then
    docker rm -f "$NAME" >/dev/null && echo "removed $NAME"
  else
    echo "$NAME was not started by this script; leaving it alone (remove it with: docker rm -f $NAME)" >&2
    return 1
  fi
  if [[ -n "$DATA_DIR" ]]; then
    echo "data in $DATA_DIR is kept; its files are owned by the container user (remove with sudo)"
  fi
}

case "${1:-}" in
  start) start ;;
  check) check ;;
  stop) stop ;;
  *) echo "usage: $0 {start|check|stop}" >&2; exit 2 ;;
esac
