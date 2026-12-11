# Failure simulation

For the local Docker lab only. Start it with `./scripts/lab-up.sh`, then:

```bash
./scripts/simulate.sh <scenario>
./scripts/simulate.sh recover
```

| Scenario | What happens | Watch |
|---|---|---|
| `slow-consumer` | 250 ms per order (about 4/s against 20/s produced) | lag grows |
| `consumer-crash` | order consumer killed | group `Empty`, lag grows |
| `restart-storm` | five restarts | rebalances |
| `hot-partition` | 80% of orders share a key | one partition's rate and lag |
| `database-slowdown` | 300 ms inside PostgreSQL per order | dependency p95, lag |
| `processing-errors` | 30% of attempts throw | failures, retries, `orders-dlq` |
| `broker-down` | broker 3 stopped | under-replicated partitions |
| `retention-expiry` | consumer stopped, `orders` retention 30 s | `TruncatedByRetention`. Deletes lab records |
| `traffic-surge` | 200 orders/s | ingress above consumption |

Dashboard: http://localhost:3001/d/kafkapilot (anonymous, read-only).
