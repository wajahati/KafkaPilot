#!/usr/bin/env bash
# Starts the lab and returns once all brokers are healthy, the topics exist and the demo consumers have joined their groups.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --build --wait kafka-1 kafka-2 kafka-3

# name:partitions (consumers dead-letter to <topic>-dlq)
for spec in orders:6 payments:3 notifications:3 orders-dlq:3 payments-dlq:3 notifications-dlq:3 retry-events:3; do
  docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 \
    --create --if-not-exists --topic "${spec%:*}" --partitions "${spec#*:}" \
    --replication-factor 3 --config min.insync.replicas=2
done

# Applications start after their topics exist. Not the brokers again: on a cold CI runner this step recreated all
# three (their created time was this step's), which emptied the cluster of the topics made above.
apps=()
while IFS= read -r service; do apps+=("$service"); done < <(docker compose config --services | grep -v '^kafka-')
docker compose up -d --build --wait --no-deps "${apps[@]}"

# The demo applications have no health check, so --wait returns when they run, not when their consumers have joined.
for _ in $(seq 60); do
  groups=$(docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:29092 --list 2>/dev/null || true)
  [ "$(grep -cxE 'order-processing|payment-processing|notification-sending' <<<"$groups")" -eq 3 ] && break
  sleep 2
done
if [ "$(grep -cxE 'order-processing|payment-processing|notification-sending' <<<"$groups")" -ne 3 ]; then
  echo "The demo consumers did not join their groups within two minutes. Groups seen:" >&2
  echo "$groups" >&2
  exit 1
fi

echo "Kafka ready on localhost:9092,localhost:9093,localhost:9094"
echo "PostgreSQL on localhost:5432, collector health on http://localhost:8080/health"
echo "Prometheus http://localhost:9090, Grafana http://localhost:3001"
