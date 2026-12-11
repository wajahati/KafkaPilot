# Competitive and technical research

Researched 2026-12-11. The six repositories were shallow-cloned and read (not executed).
"Not found" means not found in the files read, which is weaker than "does not exist".

## Summary

| Project | Language / MCP SDK | Transport | Kafka client | Tools | Resources / prompts | Diagnostics |
|---|---|---|---|---|---|---|
| confluentinc/mcp-confluent | TypeScript, `@modelcontextprotocol/sdk` | stdio, Streamable HTTP, SSE | `@confluentinc/kafka-javascript` | 70+ (Kafka, Flink, Connect, Schema Registry, catalog, billing) | none found | Live lag; Flink and Connector health |
| sanjay-amu/kafka-sentinel-mcp | Python, `mcp` FastMCP 1.x | stdio | `confluent-kafka` | 8, read-only | none / none | Lag, durability audit, replay readiness, snapshot bundle |
| tuannvm/kafka-mcp-server | Go, `mark3labs/mcp-go` | stdio, Streamable HTTP | `franz-go` | 9 | 4 / 4 | Health, under-replication and lag reports |
| wklee610/kafka-mcp | Python, `fastmcp` | stdio | `confluent-kafka` | 18 | none / none | Health from Prometheus JMX exporter |
| lehtinentimo/kafka-mcp-server | TypeScript, official SDK | stdio | `@confluentinc/kafka-javascript` | 9 | none / none | none |
| CefBoud/kafka-mcp-server | Go, `mark3labs/mcp-go` | stdio | `IBM/sarama` | 9 | none found | Lag inside group description |

None of the six persists history, computes rates or trends, correlates application metrics, or
evaluates rules that return evidence and missing evidence.

## Per project

### confluentinc/mcp-confluent (MIT, active)
- **Tools:** topics, produce, consume, partition offsets, consumer groups and lag, topic config; Flink, Connect, Schema Registry, Tableflow, metrics, billing, docs search.
- **Security:** tool allow/block lists, API key for HTTP, `Host` header allow-list against DNS rebinding, OAuth (PKCE) for Confluent Cloud, read-only tool annotations.
- **Testing:** large Vitest unit suite plus integration tests (a Compose file for Confluent Platform).
- **Strengths:** most mature. Lag handling is correct: never-committed partitions return `null`, per-partition errors are surfaced, 64-bit arithmetic.
- **Limitations:** oriented to the Confluent platform; lag is a point-in-time value; consume uses a new random group per call.
- **Improvement for us:** history, rate analysis, cause correlation. Copy the "unknown is `null`, never 0" contract.

### sanjay-amu/kafka-sentinel-mcp (MIT, small)
- **Tools:** `list_topics`, `list_consumer_groups`, `cluster_health`, `consumer_lag`, `topic_audit`, `partition_state`, `replay_readiness`, `incident_snapshot`.
- **Security:** read-only by construction (a test greps for mutation APIs), no commits, SASL/SSL from environment, structured permission-denied result.
- **Testing:** mocked unit tests and a real-broker Testcontainers suite, both in CI.
- **Strengths:** good safety thinking. It documents that requesting metadata for a named topic can auto-create it.
- **Limitations:** lag reported as `-1` when unknown; no history; thresholds are constants; creates a consumer with the target group's `group.id` to read committed offsets.
- **Improvement for us:** read offsets through the Admin API only, so we never act as the target group.

### tuannvm/kafka-mcp-server (Go)
- **Tools:** `produce_message`, `consume_messages`, `list_brokers`, `describe_topic`, `list_consumer_groups`, `describe_consumer_group`, `describe_configs`, `cluster_overview`, `list_topics`.
- **Resources:** overview, health check, under-replicated partitions, consumer lag report. **Prompts:** the same four.
- **Security:** SASL PLAIN/SCRAM, TLS, OAuth 2.1 on HTTP. No read-only switch found.
- **Testing:** unit tests plus Testcontainers Kafka tests. README says MIT; GitHub detects no license file.
- **Limitations:** a partition with no committed offset is reported as **lag 0**; consume reuses one group-configured client and accumulates subscribed topics across calls.

### wklee610/kafka-mcp (Apache-2.0)
- **Tools:** cluster, topic admin (create/delete/partitions/configs), consume, produce, group offsets, reset and rewind, JMX-derived health and metrics.
- **Security:** wide SASL/TLS support. Write tools are always registered; offset reset has a state guard that `force=True` bypasses. No read-only mode found.
- **Testing:** mocked unit tests for config, factory and metrics.
- **Strengths:** dry-run for offset changes; honest use of a JMX exporter for broker metrics.
- **Limitations:** no commit is turned into `high - low` lag, and an unknown value into 0; both look like measurements.

### lehtinentimo/kafka-mcp-server (MIT)
- **Tools:** list/describe/create/delete topic, produce, consume, cluster info, list/describe consumer group.
- **Security:** bootstrap servers only (no SASL/TLS options); writes always enabled.
- **Testing:** mocked Vitest, CI with lint and format.
- **Limitations:** brokers are inferred from partition leaders and replicas; no lag.

### CefBoud/kafka-mcp-server (Go, inactive since 2025-04)
- **Tools:** list/create topics, topic offsets, describe cluster, list/describe groups, consume, produce, and a "multiplex" batching tool.
- **Security:** `--read-only` flag, default off; no SASL options found.
- **Testing:** no test files. No license detected.
- **Limitations:** lag is `end - committed` even when committed is `-1`; describe-groups walks every group.

## Apache KIP-1318

[KIP-1318: Model Context Protocol (MCP) Server for Apache Kafka](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/421953714/KIP-1318+Model+Context+Protocol+MCP+Server+for+Apache+Kafka)

- Status: **Under Discussion** (page last updated 2026-08-01). No vote thread found. [KAFKA-20436](https://issues.apache.org/jira/browse/KAFKA-20436) is open and unassigned.
- Proposes a Java server in `tools/mcp-server`: stdio and Streamable HTTP, a broad administrative tool set, `kafka://` resources, default-secure tool exposure, approval tokens, prefix scoping.
- Discussion thread content could not be verified.
- Takeaway: if accepted, generic admin tooling becomes commodity. Diagnostics is where KafkaPilot should compete.

## Confluent MCP documentation

- [Managed MCP servers](https://docs.confluent.io/cloud/current/ai/ai-tools/managed-mcp-server.html): Streamable HTTP, OAuth or API key, mostly read-only, diagnostics for Connect and Flink, 1-10 messages per consume.
- [Open-source server](https://docs.confluent.io/cloud/current/ai/ai-tools/open-source-mcp-server.html): community-supported.
- No consumer-lag root-cause analysis found in the pages read.

## SDK and client findings (from the restored packages)

**ModelContextProtocol 2.4.1** (official C# SDK): `WithStdioServerTransport`, `WithHttpTransport` + `MapMcp`, attribute-based tools/resources/prompts, `WithRequestFilters`, `AddAuthorizationFilters` (HTTP), `McpClient` + `StdioClientTransport` for tests.

**Confluent.Kafka 2.16.0** `IAdminClient` offers: `DescribeClusterAsync`, `DescribeTopicsAsync`, `DescribeConfigsAsync`, `ListConsumerGroupsAsync`, `DescribeConsumerGroupsAsync`, `ListConsumerGroupOffsetsAsync`, `ListOffsetsAsync` (with isolation level).

Not offered by the .NET Admin client (no such method found):

| Missing | Effect | Alternative |
|---|---|---|
| DescribeLogDirs | no partition size on disk | JMX exporter |
| Partition reassignment listing | cannot explain URP caused by a reassignment | state as missing evidence |
| KRaft quorum description | no quorum lag | JMX exporter |
| Rebalance history | Admin shows only current group state | consumer instrumentation; snapshot comparison |

## Kafka documentation notes (4.4)

- Offsets are retained 7 days by default after a group becomes empty (`offsets.retention.minutes=10080`).
- `read_committed` consumers can read only to the last stable offset, below the high watermark while transactions are open. Lag must state which end offset it used.
- KIP-848 groups (`group.protocol=consumer`) have states `Empty, Assigning, Reconciling, Stable, Dead`; classic groups `Empty, PreparingRebalance, CompletingRebalance, Stable, Dead`.
- Broker MBeans (verified): `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec|BytesInPerSec`, `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions|UnderMinIsrPartitionCount|IsrShrinksPerSec|IsrExpandsPerSec`, `kafka.controller:type=KafkaController,name=ActiveControllerCount`.
- Still to verify against a running broker: `OfflinePartitionsCount` and consumer client metric names.
- Sources: [monitoring](https://kafka.apache.org/44/operations/monitoring/), [rebalance protocol](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/), [broker configs](https://kafka.apache.org/44/configuration/broker-configs/), [consumer configs](https://kafka.apache.org/44/configuration/consumer-configs/).

## Differentiation

1. Deterministic rules in a library independent of MCP; each finding carries evidence, missing evidence and verification steps.
2. Persisted snapshots, so trends and drain time come from measurements.
3. Correlation with application metrics (processing latency, errors, rebalances), which Kafka APIs do not provide.
4. Unknown stays unknown: no sentinel `-1` or fake `0` in lag totals, with coverage reported.
5. Diagnostics proven by test not to change committed offsets.

No code is copied from any of these projects.
