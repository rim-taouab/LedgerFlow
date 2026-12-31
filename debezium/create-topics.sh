#!/usr/bin/env bash
# Create the CDC topics explicitly, with fixed partitions and retention, so they
# do not depend on broker auto-creation defaults. Idempotent: re-running is safe
# (an "already exists" topic is left as-is). Run via `make connector`.
set -euo pipefail

PARTITIONS="${CDC_TOPIC_PARTITIONS:-3}"
REPLICAS=1
RETENTION_MS="${CDC_TOPIC_RETENTION_MS:-604800000}"  # 7 days
COMPOSE="${COMPOSE:-docker compose}"

# <topic.prefix>.<schema>.<table> for each captured table, plus the DLQ and the
# Debezium heartbeat topic.
DATA_TOPICS=(
  cdc.public.customers
  cdc.public.products
  cdc.public.orders
  cdc.public.order_items
  cdc.public.payments
  cdc.public.debezium_heartbeat
)
DLQ_TOPIC="cdc.dlq"
HEARTBEAT_TOPIC="__debezium-heartbeat.cdc"

rpk() { $COMPOSE exec -T redpanda rpk "$@"; }

create_topic() {
  local name="$1" parts="$2"
  if rpk topic list | awk '{print $1}' | grep -qx "$name"; then
    echo "  = $name (exists)"
  else
    rpk topic create "$name" -p "$parts" -r "$REPLICAS" -c "retention.ms=$RETENTION_MS" >/dev/null
    echo "  + $name (p=$parts, retention.ms=$RETENTION_MS)"
  fi
}

echo "Creating CDC topics (partitions=$PARTITIONS, replicas=$REPLICAS):"
for t in "${DATA_TOPICS[@]}"; do
  create_topic "$t" "$PARTITIONS"
done
create_topic "$DLQ_TOPIC" "$PARTITIONS"
# Heartbeat is a single logical stream; one partition is enough.
create_topic "$HEARTBEAT_TOPIC" 1
echo "done."
