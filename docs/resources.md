# Resource reference

MCP resources give an agent context without a tool call. All are read-only text.

| URI | Type | Content |
|---|---|---|
| `kafkapilot://clusters` | JSON | the configured cluster name, bootstrap servers, security protocol, and which capabilities are on (lag history, application metrics, saved reports). Credentials are never included |
| `kafkapilot://cluster/metadata` | JSON | cluster id and brokers |
| `kafkapilot://cluster/health` | JSON | health verdict with offline and under-replicated partitions |
| `kafkapilot://topics` | JSON | non-internal topics with partition count and replication factor |
| `kafkapilot://consumer-groups` | JSON | groups with state and member count (first 50, with a truncation flag) |
| `kafkapilot://diagnostics/latest` | JSON | the ten most recent saved runs and the rules that fired. Runs are saved by `generate_incident_report`; without a database this says so |
| `kafkapilot://rules` | Markdown | what each diagnostic rule means, followed by the thresholds currently in effect |
| `kafkapilot://docs/kafka-operations` | Markdown | short Kafka operations reference: group states, lag, durability, rebalances, skew |

Only one cluster is configured per server process.
