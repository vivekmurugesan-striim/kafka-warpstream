#!/usr/bin/env bash
# =============================================================================
# Samples the WarpStream agent's Prometheus metrics twice and prints, for the
# interval in between, how many Schema Registry and Produce requests the agent
# served per second and their average latency.
#
# Use it while a pipeline (e.g. Striim KafkaWriter) is running to see where
# the producer spends its time. Runs on the Docker host (needs curl and awk):
#
#   bash scripts/ws-sample.sh            # 60 s sample, http://localhost:8090/metrics
#   bash scripts/ws-sample.sh 30 http://localhost:8090/metrics
#
# Reading the output: calls/s x avg ms/call close to 1000 ms means a client is
# waiting on that operation almost all the time, e.g. 7 calls/s x 140 ms.
# =============================================================================
S=${1:-60}
URL=${2:-http://localhost:8090/metrics}
snap() {
  curl -s "$URL" | awk '
    /^warpstream_agent_schema_registry_request_latency_(count|sum)\{/ {
      match($0, /schema_registry_operation="[^"]*"/); op=substr($0, RSTART+27, RLENGTH-28)
      kind = ($0 ~ /_count\{/) ? "count" : "sum"
      print "SR|" op "|" kind, $NF }
    /^warpstream_agent_kafka_request_latency_(count|sum)\{/ && /kafka_key="Produce"/ {
      kind = ($0 ~ /_count\{/) ? "count" : "sum"
      print "KAFKA|Produce|" kind, $NF }
' |
  awk '{a[$1]+=$2} END {for (k in a) print k, a[k]}'
}
if ! curl -sf -o /dev/null "$URL"; then
  echo "Cannot read $URL - is the warpstream container up and its HTTP port published?" >&2
  exit 1
fi
echo "Sampling $URL for ${S}s..."
A=$(snap); sleep "$S"; B=$(snap)
{ printf '%s\n' "$A" | sed 's/^/A /'; printf '%s\n' "$B" | sed 's/^/B /'; } | awk -v S="$S" '
  NF == 3 { v[$1 SUBSEP $2] = $3; keys[$2] = 1 }
  END {
    printf "%-9s %-34s %12s %14s\n", "Type", "Operation", "calls/sec", "avg ms/call"
    rows = 0
    for (k in keys) {
      split(k, p, "|"); if (p[3] != "count") continue
      base = p[1] "|" p[2]
      dc = v["B" SUBSEP base "|count"] - v["A" SUBSEP base "|count"]
      ds = v["B" SUBSEP base "|sum"]   - v["A" SUBSEP base "|sum"]
      if (dc <= 0) continue
      printf "%-9s %-34s %12.1f %14.1f\n", p[1], p[2], dc / S, ds / dc * 1000
      rows++
    }
    if (rows == 0) print "(no Schema Registry or Produce requests during the sample)"
  }'
