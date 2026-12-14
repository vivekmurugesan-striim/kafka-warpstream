#!/usr/bin/env bash
# Produce N sample JSON messages to a topic.
#   docker compose exec kafka-cli bash /scripts/produce.sh [topic] [count]
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-warpstream:9092}"
TOPIC="${1:-orders}"
COUNT="${2:-100}"

echo ">> Producing ${COUNT} messages to '${TOPIC}' via ${BOOTSTRAP}"
for n in $(seq 1 "${COUNT}"); do
  printf 'key-%d|{"id":%d,"ts":"%s","value":%d}\n' \
    "$n" "$n" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$RANDOM"
done | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "${BOOTSTRAP}" --topic "${TOPIC}" \
         --property parse.key=true --property key.separator='|'
echo ">> Done."
