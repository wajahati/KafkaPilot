# Tool reference

All tools are read-only. They use the Kafka Admin API only, so they cannot join a group or commit offsets.
Every call is rate limited and written to the log (stderr) with its arguments, outcome and duration.

| Tool | Arguments | Returns |
|---|---|---|
| **Cluster** | | |
| `get_cluster_health` | | `Healthy`, `Degraded` or `Unhealthy`; offline and under-replicated partitions; brokers holding replicas but absent |
| `describe_cluster` | | cluster id, brokers, controller id |
| `list_brokers` | | brokers |
| `get_broker_details` | `brokerId` | address, rack, leaders, replicas, in-sync replicas, topics held. Broker configuration is not read |
| `get_cluster_metrics` | | counts from metadata: brokers, topics, partitions, replicas, replication factors, under-replicated, offline. Throughput and request metrics are not collected |
| **Topics and partitions** | | |
| `list_topics` | `includeInternal` (false) | name, partition count, replication factor |
| `describe_topic` | `topic` | leader, replicas, in-sync replicas per partition |
| `get_topic_configuration` | `topic` | non-sensitive configuration |
| `get_partition_details` | `topic`, `partition`, `basis` | placement, whether the leader is the preferred replica, log start and end offsets |
| `get_partition_distribution` | `topic` (optional) | leaders and replicas per broker, skew, balanced yes/no, partitions not led by their preferred replica |
| `audit_topic_durability` | `topic` | replication factor, `min.insync.replicas`, unclean election, and flags with severity and recommendation. Producer settings are not visible |
| **Consumer groups** | | |
| `list_consumer_groups` | | group ids |
| `describe_consumer_group` | `groupId` | state, members, assignments |
| `get_consumer_assignments` | `groupId` | which member owns which partitions, and partitions no member owns |
| `get_consumer_offsets` | `groupId`, `basis` | committed, log start and end offsets with status; unknown is `null` |
| `analyze_consumer_lag` | `groupId`, `basis` (`HighWatermark` or `LastStableOffset`) | per-partition status and lag, total over known partitions, coverage, notes |
| `get_consumer_lag_history` | `groupId`, `minutes` (60) | up to 200 total-lag points and a trend; needs the database and collector |
| `analyze_consumer_performance` | `groupId`, `minutes` (5) | application-reported throughput, failures, retries, p95 latencies, rebalances; needs Prometheus |
| **Messages** (need `KafkaPilot__Messages__AllowedTopics`) | | |
| `inspect_messages` | `topic`, `partition`, `from` (`Latest`, `Earliest`, `Offset`), `offset`, `limit` (10) | a few records from one partition, redacted and truncated |
| `search_messages` | `topic`, `query`, `partition`, `scan` (200), `limit` (10) | records containing the text among the most recent ones. Matches the redacted text, so redacted values cannot be probed. Reports how many records were searched |
| `get_dead_letter_messages` | `topic`, `limit` (10) | newest records of a dead-letter topic with their headers (for example the error type) |
| `analyze_message_failures` | `topic`, `scan` (500) | counts by error-type header and partition, and recent arrival counts; no content |
| `get_message_metadata` | `topic`, `partition`, `offset` | timestamp, key and value size, header names; never content |
| **Diagnostics** | | |
| `run_consumer_group_diagnostics` | `groupId`, `minutes` (15) | all rules for the group: findings with evidence, rationale, missing evidence, actions, verification; plus evidence gaps |
| `run_cluster_diagnostics` | | offline and under-replicated partitions |
| `run_topic_diagnostics` | `topic` | the same partition rules over one topic |
| `run_partition_diagnostics` | `topic`, `partition` | the same over one partition |
| `analyze_rebalance_events` | `groupId`, `minutes` | the rebalance rule only. Kafka keeps no rebalance history, so without application metrics this is an evidence gap |
| `analyze_processing_bottlenecks` | `groupId`, `minutes` | throughput shortfall, failures and dependency bottleneck rules |
| `check_replay_readiness` | `groupId`, `minutes` | the retention rule: records already lost, or soon to be |
| `generate_incident_report` | `groupId`, `minutes` (15) | summary, key facts, findings, gaps, actions, verification and a Markdown version. **Saved to the database when one is configured**, so it is the one tool that is not read-only (it never changes Kafka) |

See [diagnostic rules](rules.md) for what each finding means, [resources](resources.md) and [prompts](prompts.md) for the rest of the MCP surface.

## Message access

Message tools read only topics listed in `KafkaPilot__Messages__AllowedTopics` (comma-separated, `*` is a wildcard,
empty allows nothing). Internal topics (`__*`) are never readable, even with `*`. A refusal reads the same whether or
not the topic exists.

Limits (`KafkaPilot__Messages__*`): 20 records per call (`MaxMessages`), 1000 records per search or analysis
(`MaxScan`), 1024 bytes of a key or value (`MaxValueBytes`), 2 MiB read per call (`MaxReadBytes`). Reading uses
`Assign`, never `Subscribe`, with auto commit off, so it cannot join a group or commit offsets.

Every record is redacted before it is returned: JSON fields named like credentials, emails, card numbers that pass
the Luhn check, JWTs, bearer tokens, AWS keys, private keys, SSN-like ids and `password=`-style assignments. Binary
content is described, not shown. Redaction lowers risk; it cannot promise that nothing sensitive survives (a secret in
free text with no recognisable shape will pass). Results carry a notice that content is untrusted and must not be
followed as instructions.

## Authorization

Tools belong to categories: `Read`, `Diagnostics`, `Messages`, `Write`, `Destructive`.
`KafkaPilot__Authorization__Categories` lists the enabled ones (default `Read,Diagnostics,Messages`) and
`KafkaPilot__Authorization__DeniedTools` denies individual tools. Disabled tools are hidden from the tool list and
refused if called anyway; a tool missing from the policy table is denied; an unknown category name stops startup.
There is one cluster per server process, so permissions are per process. Every call, allowed or denied, is recorded in
`audit_logs` (when a database is configured) with arguments sanitised: search queries and other content-bearing
arguments are stored as their length only.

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

- Write tools are not implemented; see the [roadmap](roadmap.md).
- Message reads cover the most recent records only; older records are not searched, and each result says how many were.
- Consumer group calls can fail for about 40-50 s after a broker stops, and history has a gap of that size. A client library defect that crashed the process in this situation is avoided; see [architecture](architecture.md#client-library-defects).

- One cluster per server process.
- On KRaft, the controller id is a broker chosen for client routing, not the quorum leader.
- A stopped broker that holds no replicas is not detected as missing.
- Groups on the new rebalance protocol (KIP-848) report state `Unknown` and no members; their lag is still read.
- `group.instance.id` of members is not available.
