#!/usr/bin/env bash
# Create or update the Debezium connector, then wait until it and its task are RUNNING.
# PUT /connectors/<name>/config is idempotent, so this is safe to run again after edits.
#
#   ./connect/register.sh                      # local docker
#   CONNECT_URL=http://connect:8083 ./connect/register.sh
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
NAME="${CONNECTOR_NAME:-claims-source}"
CONFIG="$(dirname "$0")/claims-source.json"

echo "registering $NAME at $CONNECT_URL"
curl -sf -X PUT -H 'Content-Type: application/json' --data @"$CONFIG" \
  "$CONNECT_URL/connectors/$NAME/config" > /dev/null

for _ in $(seq 1 60); do
  status="$(curl -sf "$CONNECT_URL/connectors/$NAME/status" || true)"
  connector_state="$(echo "$status" | python3 -c 'import json,sys; print(json.load(sys.stdin)["connector"]["state"])' 2>/dev/null || echo UNKNOWN)"
  task_state="$(echo "$status" | python3 -c 'import json,sys; t=json.load(sys.stdin)["tasks"]; print(t[0]["state"] if t else "NONE")' 2>/dev/null || echo UNKNOWN)"

  if [ "$connector_state" = "RUNNING" ] && [ "$task_state" = "RUNNING" ]; then
    echo "$NAME is RUNNING"
    exit 0
  fi
  if [ "$task_state" = "FAILED" ]; then
    echo "task FAILED:" >&2
    echo "$status" | python3 -m json.tool >&2
    exit 1
  fi
  sleep 2
done

echo "timed out waiting for $NAME (connector=$connector_state task=$task_state)" >&2
exit 1
