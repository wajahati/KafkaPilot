# Tool reference

All tools are read-only. They use the Kafka Admin API only, so they cannot join a group or commit offsets.
Every call is rate limited and written to the log (stderr) with its arguments, outcome and duration.

| Tool | Arguments | Returns |
|---|---|---|
| `get_cluster_health` | | `Healthy`, `Degraded` or `Unhealthy`; offline and under-replicated partitions; brokers holding replicas but absent |
| `describe_cluster` | | cluster id, brokers, controller id |
| `list_brokers` | | brokers |
| `list_topics` | `includeInternal` (false) | name, partition count, replication factor |
| `describe_topic` | `topic` | leader, replicas, in-sync replicas per partition |
| `get_topic_configuration` | `topic` | non-sensitive configuration |
| `list_consumer_groups` | | group ids |
| `describe_consumer_group` | `groupId` | state, members, assignments |
| `get_consumer_lag_history` | `groupId`, `minutes` (60) | up to 200 total-lag points and a trend; needs the database and collector |
| `analyze_consumer_performance` | `groupId`, `minutes` (5) | application-reported throughput, failures, retries, p95 latencies, rebalances; needs Prometheus |
| `run_consumer_group_diagnostics` | `groupId`, `minutes` (15) | all rules for the group: findings with evidence, rationale, missing evidence, actions, verification; plus evidence gaps |
| `run_cluster_diagnostics` | | offline and under-replicated partitions |
| `generate_incident_report` | `groupId`, `minutes` (15) | summary, key facts, findings, gaps, actions, verification and a Markdown version. **Saved to the database when one is configured**, so it is the one tool that is not read-only (it never changes Kafka) |
| `analyze_consumer_lag` | `groupId`, `basis` (`HighWatermark` or `LastStableOffset`) | per-partition status and lag, total over known partitions, coverage, notes |

See [diagnostic rules](rules.md) for what each finding means.

## Reading lag

| Status | Meaning |
|---|---|
| `Ok` | lag = end offset - committed offset |
| `NoCommittedOffset` | never committed; lag is `null` |
| `TruncatedByRetention` | lag covers what is still readable; `lostToRetention` was deleted unconsumed |
| `CommittedBeyondEnd` | committed offset is past the end; lag is `null` |
| `Unavailable` | offsets could not be read; lag is `null` |

## Reading a trend

`direction` is `InsufficientData`, `Growing`, `Stable` or `Shrinking`, from the least-squares slope of total lag.
Rates are offsets per second. `estimatedDrainTime` is present only when consumption exceeds ingress.
If the newest sample is old (collector stopped), `direction` is `InsufficientData` and a note says so.
Samples before an offset reset are ignored, and partitions without complete offsets are excluded; `notes` says so.

## Limits

- Consumer group calls can fail for about 40-50 s after a broker stops, and history has a gap of that size. A client library defect that crashed the process in this situation is avoided; see [architecture](architecture.md#client-library-defects).

- One cluster per server process.
- On KRaft, the controller id is a broker chosen for client routing, not the quorum leader.
- A stopped broker that holds no replicas is not detected as missing.
- Groups on the new rebalance protocol (KIP-848) report state `Unknown` and no members; their lag is still read.
- `group.instance.id` of members is not available.
