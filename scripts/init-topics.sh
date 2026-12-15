#!/usr/bin/env bash
# Waits for the WarpStream agent, creates demo topics and seeds sample messages.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-warpstream:9092}"
BIN=/opt/kafka/bin

echo ">> Waiting for WarpStream agent at ${BOOTSTRAP} ..."
for i in $(seq 1 60); do
  if "${BIN}/kafka-broker-api-versions.sh" --bootstrap-server "${BOOTSTRAP}" >/dev/null 2>&1; then
    echo ">> WarpStream agent is reachable."
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "!! WarpStream agent not reachable after 120s" >&2
    exit 1
  fi
  sleep 2
done

create_topic() {
  local topic="$1" partitions="$2"; shift 2
  echo ">> Creating topic ${topic} (partitions=${partitions})"
  "${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists --topic "${topic}" --partitions "${partitions}" "$@"
}

create_topic orders        6 --config retention.ms=86400000
create_topic customers     3 --config cleanup.policy=compact
create_topic events.raw    1
# Schema Registry demo topics (records written by init-schemas.sh)
create_topic orders-avro     3
create_topic customers-proto 1

echo ">> Topics now in the cluster:"
"${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --list

echo ">> Seeding sample keyed JSON messages into 'orders'"
{
  for n in $(seq 1 20); do
    printf 'order-%d|{"orderId":%d,"customerId":"cust-%d","amount":%d.%02d,"status":"CREATED"}\n' \
      "$n" "$n" $(( (n % 5) + 1 )) $(( RANDOM % 500 )) $(( RANDOM % 100 ))
  done
} | "${BIN}/kafka-console-producer.sh" --bootstrap-server "${BOOTSTRAP}" --topic orders \
      --property parse.key=true --property key.separator='|'

echo ">> Seeding sample messages into 'customers'"
{
  for n in 1 2 3 4 5; do
    printf 'cust-%d|{"customerId":"cust-%d","name":"Customer %d","tier":"gold"}\n' "$n" "$n" "$n"
  done
} | "${BIN}/kafka-console-producer.sh" --bootstrap-server "${BOOTSTRAP}" --topic customers \
      --property parse.key=true --property key.separator='|'

echo ">> Done. Open http://localhost:8085 (Kafbat UI) or http://localhost:8082 (Redpanda Console)."
