#!/usr/bin/env bash
# Registers demo schemas in the WarpStream Schema Registry and produces
# Avro / Protobuf encoded sample records.
# Note: WarpStream's Schema Registry supports AVRO and PROTOBUF (not JSON Schema).
set -euo pipefail

SR="${SCHEMA_REGISTRY_URL:-http://warpstream:9094}"
BOOTSTRAP="${BOOTSTRAP:-warpstream:9092}"
CT="Content-Type: application/vnd.schemaregistry.v1+json"

echo ">> Waiting for Schema Registry at ${SR} ..."
for i in $(seq 1 60); do
  if curl -fsS "${SR}/subjects" >/dev/null 2>&1; then
    echo ">> Schema Registry is reachable."
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "!! Schema Registry not reachable after 120s" >&2
    exit 1
  fi
  sleep 2
done

# Turn a schema file into a JSON string literal for the REST payload.
as_json_string() {
  sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' "$1" | tr -d '\n' | tr -s ' '
}

register() {
  local subject="$1" type="$2" file="$3"
  echo ">> Registering ${type} schema for subject '${subject}'"
  curl -fsS -X POST -H "${CT}" \
    --data "{\"schemaType\":\"${type}\",\"schema\":\"$(as_json_string "${file}")\"}" \
    "${SR}/subjects/${subject}/versions"
  echo
}

# 1. Register schemas explicitly through the REST API (TopicNameStrategy)
register orders-avro-value     AVRO  /schemas/order.avsc
register customers-proto-value PROTOBUF /schemas/customer.proto

# 2. Set per-subject compatibility
echo ">> Setting BACKWARD compatibility on 'orders-avro-value'"
curl -fsS -X PUT -H "${CT}" --data '{"compatibility":"BACKWARD"}' \
  "${SR}/config/orders-avro-value"
echo

echo ">> Subjects now registered:"
curl -fsS "${SR}/subjects"
echo

# 3. Produce Avro records (serializer looks up the registered schema id)
echo ">> Producing Avro records to 'orders-avro'"
NOW=$(( $(date +%s) * 1000 ))
STATUSES=(CREATED PAID SHIPPED CANCELLED)
{
  for n in $(seq 1 10); do
    printf 'order-%d\t{"orderId":%d,"customerId":"cust-%d","amount":%d.%02d,"currency":"USD","status":"%s","createdAt":%d}\n' \
      "$n" "$n" $(( (n % 5) + 1 )) $(( RANDOM % 500 )) $(( RANDOM % 100 )) \
      "${STATUSES[$(( n % 4 ))]}" "$(( NOW + n * 1000 ))"
  done
} | kafka-avro-console-producer \
      --bootstrap-server "${BOOTSTRAP}" --topic orders-avro \
      --property schema.registry.url="${SR}" \
      --property auto.register.schemas=false \
      --property use.latest.version=true \
      --property value.schema.file=/schemas/order.avsc \
      --property parse.key=true \
      --property key.serializer=org.apache.kafka.common.serialization.StringSerializer \
      --property key.separator=$'\t'

# 4. Produce Protobuf records
echo ">> Producing Protobuf records to 'customers-proto'"
TIERS=(BRONZE SILVER GOLD)
{
  for n in 1 2 3; do
    printf '{"customerId":"cust-%d","name":"Customer %d","tier":"%s"}\n' "$n" "$n" "${TIERS[$(( n - 1 ))]}"
  done
} | kafka-protobuf-console-producer \
      --bootstrap-server "${BOOTSTRAP}" --topic customers-proto \
      --property schema.registry.url="${SR}" \
      --property auto.register.schemas=false \
      --property use.latest.version=true \
      --property value.schema.file=/schemas/customer.proto

echo ">> Done. Schemas: ${SR}/subjects  |  UI: Kafbat 'Schema Registry' tab / Redpanda Console 'Schema Registry'."
