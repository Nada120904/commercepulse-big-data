#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."

COMPOSE="infra/docker-compose.yml"
TEST_FILE="/commercepulse/tests/hdfs-$(date +%s)-$$.txt"

echo "Checking HDFS DataNodes..."
docker compose -f "$COMPOSE" exec -T namenode \
  hdfs dfsadmin -report | grep 'Live datanodes (2):'

echo "Checking replication factor..."
REPLICATION=$(docker compose -f "$COMPOSE" exec -T namenode \
  hdfs getconf -confKey dfs.replication)

test "$REPLICATION" = "2"

echo "Testing HDFS write..."
docker compose -f "$COMPOSE" exec -T namenode hdfs dfs -mkdir -p /commercepulse/tests
printf 'CommercePulse test\n' |
  docker compose -f "$COMPOSE" exec -T namenode \
  hdfs dfs -put - "$TEST_FILE"
docker compose -f "$COMPOSE" exec -T namenode hdfs dfs -setrep -w 2 "$TEST_FILE"

echo "Checking HDFS health and replication..."
FSCK=$(docker compose -f "$COMPOSE" exec -T namenode \
  hdfs fsck "$TEST_FILE" -files -blocks -locations)
echo "$FSCK"

grep -q 'Status: HEALTHY' <<< "$FSCK"
grep -q 'Average block replication:.*2.0' <<< "$FSCK"

echo "HDFS TEST PASSED"
