#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
compose=(docker compose -f infra/docker-compose.yml)
topic="commercepulse-infra-$(date +%s)-$$"
path="hdfs://namenode:8020/commercepulse/tests/$topic"
"${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic "$topic" \
  --partitions 2 --replication-factor 1
printf 'message-1\nmessage-2\n' | "${compose[@]}" exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$topic"
received=$("${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "$topic" --from-beginning \
  --max-messages 2 --timeout-ms 15000)
test "$(printf '%s\n' "$received" | sort)" = $'message-1\nmessage-2'
bash infra/scripts/submit-job.sh --kafka infra/jobs/test_kafka_hdfs.py \
  --topic "$topic" --path "$path" --expected 2
# The same checkpoint must not append the first messages again.
bash infra/scripts/submit-job.sh --kafka infra/jobs/test_kafka_hdfs.py \
  --topic "$topic" --path "$path" --expected 2
printf 'message-3\n' | "${compose[@]}" exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$topic"
bash infra/scripts/submit-job.sh --kafka infra/jobs/test_kafka_hdfs.py \
  --topic "$topic" --path "$path" --expected 3
echo "KAFKA STREAMING RESTART TEST PASSED: $path"
