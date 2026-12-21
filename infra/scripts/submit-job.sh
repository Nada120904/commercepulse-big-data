#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."

options=(--master spark://spark-master:7077 --deploy-mode client)
if [ "${1:-}" = "--kafka" ]; then
  options+=(--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9)
  shift
fi
if [ "$#" -eq 0 ] || [ ! -f "$1" ]; then
  echo "Usage: bash infra/scripts/submit-job.sh [--kafka] job.py [arguments...]" >&2
  exit 1
fi
job="$1"
shift
compose=(docker compose -f infra/docker-compose.yml)
# A separate directory prevents two submissions from overwriting each other.
remote=$("${compose[@]}" exec -T spark-master mktemp -d /tmp/commercepulse-job.XXXXXX)
trap 'status=$?; "${compose[@]}" exec -T spark-master rm -rf "$remote"; exit "$status"' EXIT
"${compose[@]}" cp "$job" "spark-master:$remote/job.py"
"${compose[@]}" exec -T spark-master /opt/spark/bin/spark-submit \
  "${options[@]}" \
  --driver-memory 512m --executor-memory 1g --executor-cores 1 \
  --conf spark.cores.max=2 --conf spark.jars.ivy=/tmp/commercepulse-ivy \
  "$remote/job.py" "$@"
