#!/usr/bin/env bash
# Starts the lab and returns once all brokers are healthy and topics exist.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --build --wait kafka-1 kafka-2 kafka-3

# name:partitions (consumers dead-letter to <topic>-dlq)
for spec in orders:6 payments:3 notifications:3 orders-dlq:3 payments-dlq:3 notifications-dlq:3 retry-events:3; do
  docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 \
    --create --if-not-exists --topic "${spec%:*}" --partitions "${spec#*:}" \
    --replication-factor 3 --config min.insync.replicas=2
done

# Applications start after their topics exist.
docker compose up -d --build --wait

echo "Kafka ready on localhost:9092,localhost:9093,localhost:9094"
echo "PostgreSQL on localhost:5432, collector health on http://localhost:8080/health"
echo "Prometheus http://localhost:9090, Grafana http://localhost:3001"
