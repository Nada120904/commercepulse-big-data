#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
compose=(docker compose -f infra/docker-compose.yml)
"${compose[@]}" exec -T namenode hdfs dfsadmin -safemode wait
"${compose[@]}" exec -T namenode hdfs dfs -mkdir -p \
  /commercepulse/archive /commercepulse/checkpoints/orders_archive \
  /commercepulse/gold/indicators /commercepulse/tests
"${compose[@]}" exec -T namenode hdfs dfs -ls /commercepulse
