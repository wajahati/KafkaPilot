# Diagnostic rules

Rules are deterministic: the same evidence gives the same findings. They run in code
(`KafkaPilot.Diagnostics`), never in the model that calls the tools.

## Finding fields

| Field | Meaning |
|---|---|
| `ruleId`, `severity` | `Info`, `Warning` or `Critical` |
| `kind` | `ConfirmedObservation` (measured) or `InferredExplanation` (consistent with the measurements, not proven) |
| `description` | one sentence |
| `evidence` | measured facts: source, name, value, time |
| `confidenceRationale` | why the finding holds, and what it does not show. There is no numeric confidence |
| `missingEvidence` | what would settle open questions and was not collected |
| `recommendedActions`, `verificationSteps` | what to do, and how to check it worked |
| `timestamp` | when the evidence was gathered |

A report also lists `evidenceGaps`: sources that could not be read (no database, no Prometheus, stale history,
unreadable topic config). **No findings plus gaps does not mean healthy.**

## Rules

| Rule | Fires when | Kind | Needs |
|---|---|---|---|
| `ConsumerGroupInactive` | state `Empty` or `Dead`, or no members. `Critical` if lag is above zero and growing, `Warning` if above zero, else `Info`. Silent for state `Unknown` | observation | group state |
| `ConsumerLagIncreasing` | trend direction is `Growing` | observation | lag history |
| `ConsumerThroughputBelowIngress` | consumption is more than `ThroughputShortfall` (10%) below ingress | observation | lag history. Application metrics say where time goes |
| `PartitionLagImbalance` | busiest partition lag is at least `ImbalanceRatio` (3) times the median and at least `MinLagForImbalance` (100). Adds a hot-key inference when that partition's ingress is `HotPartitionIngressRatio` (3) times the median | observation | per-partition lag. History for ingress |
| `PartitionOffline` | a partition has no leader | observation | topic metadata |
| `UnderReplicatedPartitions` | fewer in-sync replicas than assigned. Names brokers that hold replicas but are absent | observation | topic metadata |
| `FrequentConsumerRebalances` | at least `RebalanceCountThreshold` (3) assignments in the window | observation | application metrics |
| `ConsumerProcessingErrors` | failed attempts reported. Severity by share of attempts: `ErrorRatioWarning` 1%, `ErrorRatioCritical` 10% | observation | application metrics |
| `DeadLettersAccumulating` | records were added, in the window, to the topic named after one the group reads plus `DeadLetterSuffix` (`orders` becomes `orders-dlq`). `Warning` at `DeadLetterRecordsWarning` (10) or more, else `Info`. One finding per dead-letter topic | observation | Kafka offsets of that topic. No message content is read |
| `PossibleDownstreamDependencyBottleneck` | dependency is at least `DependencyShare` (50%) of p95 processing time while consumption is short or lag grows | **inference** | application metrics with dependency latency |
| `IsrChurn` | a broker's leaders dropped followers from the ISR at least `IsrShrinkThreshold` (3) times in `BrokerMetricsWindow` (15 min) | observation | broker metrics |
| `PartitionSizeSkew` | largest partition of a topic (3+ reporting partitions) is at least `PartitionSizeRatio` (3) times the median and `MinPartitionSizeBytes` (1 MiB). `Info` | observation | broker metrics |
| `ReplayRetentionRisk` | `Critical` observation if retention already deleted unread records. `Warning` inference if backlog divided by ingress reaches `RetentionRiskFraction` (80%) of `retention.ms` | observation / inference | committed offsets. Retention and history for the estimate |

A rule that lacks its required evidence stays silent and the gap is listed; it does not guess.

## Configuration

`KafkaPilot:Diagnostics:*` (names as above, for example `KafkaPilot__Diagnostics__ImbalanceRatio=5`) and
`KafkaPilot:Trend:*`. Defaults are starting points; tune them to the workload. `DeadLetterSuffix` defaults to `-dlq`; an empty
value turns dead-letter evidence off.

## Known limits

- Rebalances are counted from application metrics only; there is no broker-side rebalance history.
- A dead-letter topic is found by its name (the source topic plus `DeadLetterSuffix`); Kafka records no link between the two, so a differently named one is not covered. Without one, growth is listed as a gap, not as zero.
- Dead-letter growth is counted by record timestamp, so a producer that sets old timestamps shifts it. Exception types are not part of a finding: `analyze_message_failures` reads them from the record headers, for topics on the message allow-list.
- The retention estimate assumes a steady incoming rate; the real age of the oldest unread record is not measured. `get_message_metadata` reads one record's timestamp, for topics on the message allow-list.
- Broker counters are not per partition: they say a leader dropped followers, not which partitions or why.
