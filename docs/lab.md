# Docker laboratory

```bash
./scripts/lab-up.sh        # idempotent; builds images, waits for health, creates topics
./scripts/lab-down.sh      # stop; add --volumes to delete data
```

Needs about 3.3 GiB of memory (more while tests run). Set Docker Desktop to at least 6 GB.

| Service | Address | Purpose |
|---|---|---|
| kafka-1, -2, -3 | localhost:9092, 9093, 9094 | three KRaft brokers, replication factor 3, `min.insync.replicas=2` |
| postgres | localhost:5432 | history, diagnostic runs, incident reports |
| api | http://localhost:8080 | lag collector, `/health`, `/diagnostics/...` (no authentication) |
| prometheus | http://localhost:9090 | application metrics over OTLP |
| grafana | http://localhost:3001 | dashboard `kafkapilot`, anonymous read-only |
| demo-producer | http://localhost:8091/settings | orders 20/s, plus payments and notifications |
| order-consumer, payment-consumer, notification-consumer | order consumer: http://localhost:8092/settings | groups `order-processing`, `payment-processing`, `notification-sending` |

Topics: `orders` (6 partitions), `payments` (3), `notifications` (3), `orders-dlq` (3), `payments-dlq` (3),
`notifications-dlq` (3), `retry-events` (3). Auto topic creation is off.

The Api also serves the approval endpoints (`/approvals/...`). They answer 503 until you set an approver key hash:
`APPROVER_KEY_HASH=<hash from --generate-key> ./scripts/lab-up.sh`.

Everything is bound to 127.0.0.1 and uses plaintext and default passwords: laboratory only.
Fault injection is described in [failure-simulation](failure-simulation.md).
