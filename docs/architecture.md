# Architecture

Status: first release plus the full MCP surface: JMX broker metrics, message tools, resources, prompts, approved write operations and the HTTP transport are built. Traces, OAuth, multiple clusters and an approver UI are not: see [roadmap](roadmap.md). Decisions are recorded in [adr](adr/README.md).

## Shape

Modular monolith, three hosts over one diagnostic library.

```mermaid
flowchart LR
  Client[AI client] -- MCP stdio / Streamable HTTP --> Mcp[KafkaPilot.McpServer]
  Ops[Operator] -- REST --> Api[KafkaPilot.Api<br/>snapshot collector]
  Mcp --> Diag[KafkaPilot.Diagnostics]
  Api --> Diag
  Diag --> Core[KafkaPilot.Core]
  Mcp --> Infra[KafkaPilot.Infrastructure]
  Api --> Infra
  Infra --> Core
  Infra --> Kafka[(Kafka KRaft x3)]
  Infra --> Pg[(PostgreSQL)]
  Infra --> Prom[(Prometheus)]
  Apps[Demo apps] --> Kafka
  Apps -- OTLP --> Prom
  Kafka -- JMX exporter --> Prom
  Prom --> Grafana
```

| Project | Depends on | Holds |
|---|---|---|
| Core | nothing | domain records, ports, options, exceptions |
| Diagnostics | Core | calculators, rules, evidence collection, report |
| Infrastructure | Core | Kafka, EF Core, Prometheus client, collector, redaction, audit |
| McpServer | Core, Diagnostics, Infrastructure | tools, resources, prompts, validation, authorization |
| Api | Core, Diagnostics, Infrastructure | REST, health, hosts the collector |
| DemoProducer, DemoConsumer, FailureSimulator | none of the above | lab traffic and faults |

Test projects: `Unit`, `Integration`, `Mcp`, `EndToEnd`.

## Decisions

1. **The Api host collects history, not the MCP server.** A stdio server lives only while its client is connected, so history collected there would have gaps. Without PostgreSQL the MCP server still answers live questions and lists history as missing evidence.
2. **Group state and offsets avoid the newer coordinator admin calls.** State comes from `ListGroups`; committed offsets from a short-lived consumer that uses the inspected group's id only to ask the broker. It never subscribes or assigns, so it cannot join, and auto commit is off, so it cannot commit; integration tests check that group state and offsets stay unchanged. Reasons are under "Client library defects". Message inspection, when built, uses `Assign` (never `Subscribe`) with a dedicated group id, auto commit and auto offset store off.
3. **Topic lookups use `DescribeTopics`, not metadata-by-name**, which can auto-create topics. The lab also disables auto-creation.
4. **Metrics leave applications over OTLP** into Prometheus' OTLP receiver, because the .NET Prometheus exporter has no stable release. Queries use `HttpClient` against the Prometheus HTTP API.
5. **No numeric confidence.** A finding is either a *confirmed observation* or an *inferred explanation*, with a written rationale derived from which evidence was present.
6. **Writes need out-of-band approval.** A write tool creates an `approval_requests` row; a human approves through the Api. No MCP tool can approve. Writes are off by default.
7. **One Kafka identity per configured cluster.** Per-cluster permissions decide which tool categories are allowed. Broker ACLs remain the real boundary.

## Lag semantics

`lag = endOffset - committedOffset`, where the end offset basis is explicit:
`HighWatermark` (`read_uncommitted`, default) or `LastStableOffset` (`read_committed`).

| Partition status | When | Lag |
|---|---|---|
| `Ok` | `logStart <= committed <= end` | `end - committed` |
| `NoCommittedOffset` | group never committed | unknown |
| `TruncatedByRetention` | `committed < logStart` | `end - logStart` readable; `logStart - committed` reported as lost |
| `CommittedBeyondEnd` | `committed > end` (recreated topic, truncation, or offsets sampled at different moments) | unknown |
| `Unavailable` | offline partition or request error | unknown |

Totals include only partitions with a known lag and always report coverage (`known / total`).
Offsets are not message counts on compacted or transactional topics; reports say so.

## Trends

From persisted snapshots of `(time, end, committed)` per partition:

- ingress = `Δend / Δt`, consumption = `Δcommitted / Δt`, growth = `Δlag / Δt` (least-squares slope).
- An interval where an offset moves backwards is discarded.
- A trend needs a configurable minimum number of samples and time span, otherwise it is `InsufficientData`.
- Drain time = `lag / (consumption - ingress)`, only when consumption exceeds ingress.

## Rules

Thirteen deterministic rules run over evidence gathered once by `EvidenceCollector`, so rules are pure. Missing optional
sources (history, metrics, topic configuration) become named evidence gaps in the report, never errors and never
silent. The rule interface and context live in `KafkaPilot.Diagnostics`, with the rules, because nothing else
implements them. Full description, thresholds and limits: [rules.md](rules.md).

## What needs more than the Kafka Admin API

| Signal | Source |
|---|---|
| Processing latency, errors, retries, poll interval, commit latency | application instrumentation (OTel) |
| Rebalance events | consumer rebalance handlers; fallback: membership changes between snapshots (can miss short ones) |
| Broker throughput, ISR shrink/expand | Prometheus JMX exporter |
| Partition size on disk, KRaft quorum | JMX exporter (no .NET Admin API) |
| KIP-848 group state and members | `ListGroups` shows such groups as `Dead` without members; reported as `Unknown` (see "Client library defects") |

## Persistence

`clusters`, `cluster_snapshots`, `topics`, `partition_snapshots`, `consumer_groups`,
`consumer_lag_snapshots`, `consumer_metrics`, `diagnostic_runs`, `diagnostic_findings`,
`incident_reports`, `audit_logs`, `approval_requests`. Each table is added by the milestone that reads it;
so far only `consumer_lag_snapshots` exists. UTC `timestamptz`, indexes on
`(cluster, subject, captured_at)`, configurable retention. No credentials, no message payloads.

## Security

Read-only default; input validation on every tool; per-call timeout and cancellation; rate limit
(`System.Threading.RateLimiting`); audit record per call; bounded and redacted message inspection;
message content returned as untrusted data; stdio logs go to stderr only; Streamable HTTP binds to
localhost and requires a bearer key; TLS and SASL passed to librdkafka from environment or user secrets.

## Client library defects

Three defects in Confluent.Kafka 2.16.0 (latest stable on 2026-12-11) kill the process when a broker is unreachable or restarts. They cannot be caught, and all were reproduced on Linux.

| Defect | Trigger | How KafkaPilot avoids it |
|---|---|---|
| `ListConsumerGroupsAsync` frees result errors twice ([confluent-kafka-dotnet#2691](https://github.com/confluentinc/confluent-kafka-dotnet/issues/2691); fix proposed in PR #2706) | a broker does not answer | `ListGroups` |
| `ListConsumerGroupOffsets` null dereference ([librdkafka#5611](https://github.com/confluentinc/librdkafka/pull/5611), merged, unreleased) | coordinator error, e.g. broker restart | consumer `Committed()` |
| assertion `eonce->refcnt > 0` in `DescribeConsumerGroups` and `ListConsumerGroupOffsets` ([librdkafka#4605](https://github.com/confluentinc/librdkafka/issues/4605), open; fix PRs #5397, #5679 unmerged) | coordinator request fails, e.g. broker stops | `ListGroups` and `Committed()` |

Verified: the real collector went through six broker stop/start cycles with no restart and no native crash. Previously it was restarted by Docker on every cycle.

What the older calls cost:
- A listed group with state `Dead`, no protocol type and no members is a group on the new rebalance protocol (KIP-848). Its state is reported as `Unknown`, and members are not shown. Lag still works.
- `group.instance.id` is not available.
- A long-lived admin client that saw a broker stop failed `ListGroups` and `ListGroup(id)` for the whole outage (measured over two minutes); a new client answered. Group calls therefore use a short-lived admin client (a few extra connections per call), as offsets already use a short-lived consumer. In the lab, with one broker stopped for 60 s, the collector kept recording every 15 s with no warnings; the E2E test `GroupReadsDuringOutageTests` covers it. The collector also keeps the group ids from its last successful listing and uses them if a listing fails. A group created during an outage waits for the next successful listing.
- Offsets are requested for every partition of every non-internal topic, since no call lists the topics a group committed to.
- The principal needs `Describe` on each inspected group.

Revisit when a client with the fixes ships.

## Versions (verified on NuGet and Docker Hub, 2026-12-11)

| Component | Version |
|---|---|
| .NET | 10 LTS (latest SDK 10.0.405) |
| ModelContextProtocol, .AspNetCore | 2.4.1 |
| Confluent.Kafka | 2.16.0 |
| EF Core / Npgsql provider | 10.0.16 / 10.0.4 (11.x is for .NET 11) |
| Serilog.Extensions.Hosting / Console sink | 11.0.1 / 6.1.2 |
| OpenTelemetry | 1.21.0 |
| xunit.v3 | 4.0.4 |
| Testcontainers | 4.17.0 |
| apache/kafka image | 4.4.0 |
