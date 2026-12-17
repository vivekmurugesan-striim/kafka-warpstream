#!/usr/bin/env bash
# =============================================================================
# Producer throughput benchmark: Kafka default settings vs. tuned batching,
# on 1 partition and on N partitions. Works against WarpStream or any
# Kafka-compatible cluster (e.g. Confluent) so results are comparable.
#
# Inside this stack:
#   docker compose exec kafka-cli bash /scripts/perf-test.sh
#
# Against another cluster (e.g. Confluent on the same VM), from the repo root:
#   docker run --rm --network host -v "$PWD/scripts:/scripts:ro" \
#     -e BOOTSTRAP=localhost:9092 apache/kafka:3.9.1 bash /scripts/perf-test.sh
#
# Settings (environment variables):
#   BOOTSTRAP         bootstrap servers                  (default warpstream:9092)
#   RECORD_SIZE       bytes per record                   (default 300)
#   BASELINE_RECORDS  records for scenario A (defaults)  (default 20000)
#   RECORDS           records for scenarios B and C      (default 200000)
#   PARTITIONS        partitions for scenario C          (default 12)
#   ACKS              producer acks                      (default all)
#   TUNED_PROPS       producer props for B and C         (default: see below)
#   SCENARIOS         which scenarios to run, e.g. "BC"  (default ABC)
#   CLEANUP           delete benchmark topics at the end (default true)
#   KAFKA_HEAP_OPTS   JVM heap for the producer          (default -Xmx1G)
# =============================================================================
set -euo pipefail

BIN=/opt/kafka/bin
BOOTSTRAP="${BOOTSTRAP:-warpstream:9092}"
RECORD_SIZE="${RECORD_SIZE:-300}"
BASELINE_RECORDS="${BASELINE_RECORDS:-20000}"
RECORDS="${RECORDS:-200000}"
PARTITIONS="${PARTITIONS:-12}"
ACKS="${ACKS:-all}"
SCENARIOS="${SCENARIOS:-ABC}"
CLEANUP="${CLEANUP:-true}"
# Larger batches + linger amortise WarpStream's higher per-request latency
# (writes are acknowledged only once durably stored in object storage).
TUNED_PROPS="${TUNED_PROPS:-linger.ms=100 batch.size=1048576 buffer.memory=268435456 max.request.size=16777216 compression.type=lz4}"
# The Kafka tools default to a 256 MB heap, which the 256 MB buffer.memory
# above does not fit into on large runs (java.lang.OutOfMemoryError).
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx1G}"

RUN_ID="$(date +%s)"
TOPIC_1P="perf-1p-${RUN_ID}"
TOPIC_NP="perf-${PARTITIONS}p-${RUN_ID}"
RESULTS=()

create_topic() {
  "${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --create \
    --topic "$1" --partitions "$2" >/dev/null
}

# run_scenario <label> <description> <topic> <num-records> <extra producer props...>
run_scenario() {
  local label="$1" desc="$2" topic="$3" n="$4"; shift 4
  echo ">> ${label}: ${desc} (${n} x ${RECORD_SIZE} B -> ${topic})"
  local out line
  # Only the final summary line has percentiles; progress lines do not. A
  # failing producer (e.g. out of memory) must not abort the whole run under
  # `set -e`: record the scenario as FAILED and still print the summary.
  out=$("${BIN}/kafka-producer-perf-test.sh" --topic "${topic}" \
          --num-records "${n}" --record-size "${RECORD_SIZE}" --throughput -1 \
          --producer-props bootstrap.servers="${BOOTSTRAP}" acks="${ACKS}" "$@" 2>&1) || true
  line=$(printf '%s\n' "${out}" | grep 'ms 99th' | tail -1 || true)
  if [ -z "${line}" ]; then
    local err
    err=$(printf '%s\n' "${out}" | grep -m1 -E 'Exception|Error' || true)
    echo "!! ${label} failed: ${err:-$(printf '%s\n' "${out}" | tail -1)}" >&2
    RESULTS+=("${label}|${desc}|FAILED|-|-|-")
    return
  fi
  echo "   ${line}"
  # "<n> records sent, <rps> records/sec (<mbps> MB/sec), <avg> ms avg latency, <max> ms max latency, <p50> ms 50th, <p95> ms 95th, <p99> ms 99th, ..."
  local rps mbps avg p99
  rps=$(echo "${line}"  | sed -nE 's/.* ([0-9.]+) records\/sec.*/\1/p')
  mbps=$(echo "${line}" | sed -nE 's/.*\(([0-9.]+) MB\/sec\).*/\1/p')
  avg=$(echo "${line}"  | sed -nE 's/.* ([0-9.]+) ms avg latency.*/\1/p')
  p99=$(echo "${line}"  | sed -nE 's/.* ([0-9.]+) ms 99th,.*/\1/p')
  if [ -z "${rps}" ]; then
    echo "!! ${label} failed; last output line above" >&2
    RESULTS+=("${label}|${desc}|FAILED|-|-|-")
    return
  fi
  RESULTS+=("${label}|${desc}|${rps%.*}|${mbps}|${avg%.*}|${p99%.*}")
}

cleanup() {
  if [ "${CLEANUP}" = "true" ]; then
    for t in "${TOPIC_1P}" "${TOPIC_NP}"; do
      "${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${t}" >/dev/null 2>&1 || true
    done
  fi
}
trap cleanup EXIT

echo ">> Benchmarking ${BOOTSTRAP}  (acks=${ACKS}, record size ${RECORD_SIZE} B)"
echo ">> Tuned producer props: ${TUNED_PROPS}"
echo ">> Producer JVM heap: ${KAFKA_HEAP_OPTS}"
create_topic "${TOPIC_1P}" 1
create_topic "${TOPIC_NP}" "${PARTITIONS}"

# shellcheck disable=SC2086  # TUNED_PROPS is intentionally word-split
case "${SCENARIOS}" in *A*) run_scenario A "Kafka defaults, 1 partition" "${TOPIC_1P}" "${BASELINE_RECORDS}" ;; esac
case "${SCENARIOS}" in *B*) run_scenario B "Tuned batching, 1 partition" "${TOPIC_1P}" "${RECORDS}" ${TUNED_PROPS} ;; esac
case "${SCENARIOS}" in *C*) run_scenario C "Tuned batching, ${PARTITIONS} partitions" "${TOPIC_NP}" "${RECORDS}" ${TUNED_PROPS} ;; esac

echo
printf '%-3s %-32s %14s %9s %13s %13s\n' "" "Scenario" "records/sec" "MB/sec" "avg lat (ms)" "p99 lat (ms)"
printf '%-3s %-32s %14s %9s %13s %13s\n' "---" "--------------------------------" "--------------" "---------" "-------------" "-------------"
for r in "${RESULTS[@]}"; do
  IFS='|' read -r l d rps mbps avg p99 <<<"${r}"
  printf '%-3s %-32s %14s %9s %13s %13s\n' "${l}" "${d}" "${rps}" "${mbps}" "${avg}" "${p99}"
done
