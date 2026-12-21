#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
compose=(docker compose -f infra/docker-compose.yml)
file="/commercepulse/tests/failover-$(date +%s)-$$.txt"
expected="CommercePulse failover test"
"${compose[@]}" exec -T namenode hdfs dfsadmin -report | grep 'Live datanodes (2):'
test "$("${compose[@]}" exec -T namenode hdfs getconf -confKey dfs.replication)" = 2
"${compose[@]}" exec -T namenode hdfs dfs -mkdir -p /commercepulse/tests
printf '%s\n' "$expected" | "${compose[@]}" exec -T namenode hdfs dfs -put - "$file"
"${compose[@]}" exec -T namenode hdfs dfs -setrep -w 2 "$file"
before=$("${compose[@]}" exec -T namenode hdfs fsck "$file" -files -blocks -locations)
echo "$before"
grep -q 'Status: HEALTHY' <<< "$before"
grep -q 'Average block replication:.*2.0' <<< "$before"
# Restore the DataNode even when the read fails or the test is interrupted.
trap '"${compose[@]}" start datanode2' EXIT
"${compose[@]}" stop datanode2
# Download to a temporary file: this image writes Hadoop logs to stdout.
"${compose[@]}" exec -T namenode bash -ec '
  download=$(mktemp -d)
  trap '\''rm -rf "$download"'\'' EXIT
  hdfs dfs -Ddfs.client.socket-timeout=5000 -get "$1" "$download/content"
  test "$(cat "$download/content")" = "$2"
' bash "$file" "$expected"
echo "READ WITH ONE DATANODE PASSED"
"${compose[@]}" start datanode2
for attempt in {1..30}; do
  after=$("${compose[@]}" exec -T namenode hdfs fsck "$file" -files -blocks -locations)
  if grep -q 'Status: HEALTHY' <<< "$after" && \
     grep -q 'Average block replication:.*2.0' <<< "$after"; then
    echo "$after"
    "${compose[@]}" exec -T namenode hdfs dfsadmin -report | grep 'Live datanodes (2):'
    echo "HDFS FAILOVER TEST PASSED: $file"
    trap - EXIT
    exit 0
  fi
  sleep 2
done
echo "Replication did not return to 2 within 60 seconds" >&2
exit 1
