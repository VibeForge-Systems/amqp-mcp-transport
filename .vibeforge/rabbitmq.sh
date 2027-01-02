#!/usr/bin/env bash
#
# .vibeforge/rabbitmq.sh — the merge bar's broker: RabbitMQ 4.x in a local container.
#
#   rabbitmq.sh up     start the container if it is not running, then wait for `ping`
#   rabbitmq.sh ping   the health check the merge bar runs (exit 0 only for a healthy 4.x broker)
#   rabbitmq.sh down   remove the container
#
# The health check is `rabbitmq-diagnostics -q ping`, not the deprecated `node_health_check`.
# `ping` also confirms the container runs the pinned image and that the server reports 4.x, so a
# leftover 3.x broker on the same name can never satisfy the bar.
#
# Environment (defaults in brackets). The integration tests read the same AMQP_TEST_* variables
# (src/__tests__/support/broker.ts), so one export points both at the same broker.
#   VF_RABBITMQ_CONTAINER  container name             [amqp-mcp-transport-rabbit]
#   VF_RABBITMQ_IMAGE      image `up` starts, and `ping` requires  [rabbitmq:4-management]
#   AMQP_TEST_PORT         host port for AMQP          [5672]
#   AMQP_TEST_MGMT_PORT    host port for the management HTTP API, which some
#                          integration tests read       [15672]
#   AMQP_TEST_USER         broker user `up` creates    [mcp]
#   AMQP_TEST_PASS         its password                [discovery]
# These defaults describe a throwaway local broker. Never point them at a deployment.

set -euo pipefail

container="${VF_RABBITMQ_CONTAINER:-amqp-mcp-transport-rabbit}"
image="${VF_RABBITMQ_IMAGE:-rabbitmq:4-management}"
port="${AMQP_TEST_PORT:-5672}"

# Asked as the image's own user. As root, a question that arrives before the server has made its
# .erlang.cookie makes that file as root, and the server then stops because it cannot read it.
ask() { docker exec -u rabbitmq "$container" rabbitmq-diagnostics "$@"; }

running() { [ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" = true ]; }

ping() {
  running || { echo "container $container is not running (start it: .vibeforge/rabbitmq.sh up)"; return 1; }
  local have
  have="$(docker inspect -f '{{.Config.Image}}' "$container")"
  [ "$have" = "$image" ] || { echo "container $container runs $have, not $image"; return 1; }
  ask -q ping
  local version
  version="$(ask -q server_version | tr -d '[:space:]')"
  case "$version" in
    4.*) echo "RabbitMQ $version in $container ($image)" ;;
    *) echo "container $container reports RabbitMQ '$version', not 4.x"; return 1 ;;
  esac
}

case "${1:-}" in
  up)
    if ! running; then
      docker rm "$container" >/dev/null 2>&1 || true
      docker run -d --name "$container" -p "$port:5672" -p "${AMQP_TEST_MGMT_PORT:-15672}:15672" \
        -e RABBITMQ_DEFAULT_USER="${AMQP_TEST_USER:-mcp}" \
        -e RABBITMQ_DEFAULT_PASS="${AMQP_TEST_PASS:-discovery}" \
        "$image" >/dev/null
    fi
    for _ in $(seq 1 90); do
      if ask -q ping >/dev/null 2>&1; then
        ping
        exit 0
      fi
      running || { echo "container $container exited; docker logs $container says why"; exit 1; }
      sleep 1
    done
    echo "RabbitMQ in $container did not answer ping within 90 s"
    exit 1
    ;;
  ping) ping ;;
  down) docker rm -f "$container" >/dev/null 2>&1 || true; echo "removed $container" ;;
  *) echo "usage: $0 up|ping|down"; exit 3 ;;
esac
