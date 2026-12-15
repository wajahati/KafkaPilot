# KafkaPilot

An MCP server that lets an AI agent investigate Apache Kafka problems with evidence. Thirteen deterministic
diagnostic rules, written in C#, turn Kafka metadata, stored lag history and application metrics into findings
with evidence, missing evidence, recommended actions and verification steps, and into an incident report. The model
asks questions and explains; it does not calculate or invent metrics.

**Status: first release plus the full read-only MCP surface:** 30 tools, 8 resources and 7 prompts over stdio or
authenticated Streamable HTTP, with tool-level authorization, an audit trail, and allow-listed, redacted message
access. Write operations exist but are off by default and need human approval: see the [roadmap](docs/roadmap.md).

## Quick start

Requires the .NET 10 SDK and Docker (Docker Desktop set to 6 GB or more).

```bash
./scripts/lab-up.sh                                              # Kafka x3, PostgreSQL, Prometheus, Grafana, demo apps
dotnet publish src/KafkaPilot.McpServer -c Release -o artifacts/mcp
```

The lab uses plaintext listeners and default passwords on 127.0.0.1. It is not a production setup
([lab guide](docs/lab.md)). Stop it with `./scripts/lab-down.sh`.

## Connect an MCP client

Use the absolute path of the published DLL.

Claude Code:

```bash
claude mcp add kafkapilot \
  -e "KafkaPilot__Database__ConnectionString=Host=localhost;Database=kafkapilot;Username=kafkapilot;Password=kafkapilot" \
  -e "KafkaPilot__Prometheus__Url=http://localhost:9090" \
  -e "KafkaPilot__Messages__AllowedTopics=orders-dlq,payments-dlq,notifications-dlq" \
  -- dotnet /absolute/path/to/artifacts/mcp/KafkaPilot.McpServer.dll
```

Clients configured with JSON (Claude Desktop and others):

```json
{
  "mcpServers": {
    "kafkapilot": {
      "command": "dotnet",
      "args": ["/absolute/path/to/artifacts/mcp/KafkaPilot.McpServer.dll"],
      "env": {
        "KafkaPilot__Kafka__BootstrapServers": "localhost:9092,localhost:9093,localhost:9094",
        "KafkaPilot__Database__ConnectionString": "Host=localhost;Database=kafkapilot;Username=kafkapilot;Password=kafkapilot",
        "KafkaPilot__Prometheus__Url": "http://localhost:9090",
        "KafkaPilot__Messages__AllowedTopics": "orders-dlq,payments-dlq,notifications-dlq"
      }
    }
  }
}
```

The password above is the lab default. Without the database and Prometheus settings the server still works; history
and application metrics are then reported as evidence gaps.

### Over HTTP instead of stdio

For a shared or remote server, run the same executable with the Streamable HTTP transport. It needs an API key, and it
refuses to start without one.

```bash
dotnet artifacts/mcp/KafkaPilot.McpServer.dll --generate-key laptop     # prints the key once and the config that stores its hash
export KafkaPilot__Http__Keys__laptop__Hash=<the hash printed above>
export KafkaPilot__Http__Keys__laptop__Categories=Read,Diagnostics      # optional: limit what this key may use
KafkaPilot__Transport=Http dotnet artifacts/mcp/KafkaPilot.McpServer.dll   # listens on http://127.0.0.1:8765/mcp

claude mcp add --transport http kafkapilot http://127.0.0.1:8765/mcp --header "Authorization: Bearer <the key>"
```

It listens on loopback only, checks the `Host` and `Origin` headers, and refuses plain HTTP on any other address unless
you put it behind a TLS-terminating proxy and say so. See the [security guide](docs/security.md).

## Investigate a simulated incident

1. Start the lab and connect a client as above. Everything is healthy: ask *"Run diagnostics for the
   order-processing consumer group."* and expect no findings.
2. Break the consumer: `./scripts/simulate.sh slow-consumer` (it now takes 250 ms per order).
3. Wait about two minutes for history to accumulate, then ask:
   *"Why is order-processing lag increasing? Generate an incident report."*

The agent calls `run_consumer_group_diagnostics` and `generate_incident_report`. In the lab, the report says
(numbers vary by run):

```text
2 finding(s): 0 critical, 2 warning, 0 info. Most severe: ConsumerLagIncreasing - Total lag is growing by 15.95/s.

Warning: ConsumerThroughputBelowIngress (confirmed observation)
  Consumption (4.02/s) is below the incoming rate (20/s); the backlog cannot drain at this rate.
  Evidence: ingress 20/s and consumed 4.02/s (lag history); processed 3.96/s,
            p95 processing latency 487 ms, p95 dependency latency 4.8 ms (application metrics)
  Why: ... Most processing time is spent in the application itself, not in its dependency.
```

The conclusion comes from rules over measured data. Kafka alone cannot say where the time goes; the consumer's own
metrics can.

4. Try other faults and watch different rules fire ([failure simulation](docs/failure-simulation.md)):
   `database-slowdown` (an inferred dependency bottleneck), `processing-errors`, `hot-partition`, `consumer-crash`.
5. Recover with `./scripts/simulate.sh recover` and ask again: the backlog drains and the findings clear.

Grafana shows the same incident at http://localhost:3001/d/kafkapilot.

## What you get

| Area | Tools |
|---|---|
| Cluster | `get_cluster_health`, `describe_cluster`, `list_brokers`, `get_broker_details`, `get_cluster_metrics` |
| Topics and partitions | `list_topics`, `describe_topic`, `get_topic_configuration`, `get_partition_details`, `get_partition_distribution`, `audit_topic_durability` |
| Consumer groups | `list_consumer_groups`, `describe_consumer_group`, `get_consumer_assignments`, `get_consumer_offsets`, `analyze_consumer_lag`, `get_consumer_lag_history`, `analyze_consumer_performance` |
| Writes (off by default, human approval) | `create_topic`, `produce_message`, `increase_partitions`, `alter_topic_config`, `reset_consumer_offsets`, `delete_topic`, and `get_approval_status` |
| Messages (allow-listed topics only) | `inspect_messages`, `search_messages`, `get_dead_letter_messages`, `analyze_message_failures`, `get_message_metadata` |
| Diagnostics | `run_consumer_group_diagnostics`, `run_cluster_diagnostics`, `run_topic_diagnostics`, `run_partition_diagnostics`, `analyze_rebalance_events`, `analyze_processing_bottlenecks`, `check_replay_readiness`, `generate_incident_report` |

Also 8 [resources](docs/resources.md) (cluster, topics, groups, latest diagnostics, rules, Kafka operations notes) and
7 [prompts](docs/prompts.md) (investigate lag, cluster health, imbalance, failures, rebalances; review durability;
prepare an incident report). Full reference: [tools](docs/tools.md), [rules](docs/rules.md).

## Configuration

Environment variables:

| Variable | Default |
|---|---|
| `KafkaPilot__Kafka__BootstrapServers` | the local lab |
| `KafkaPilot__Kafka__Name` | `local`; history is stored under this name, so server and collector must agree |
| `KafkaPilot__Kafka__RequestTimeout` | `00:00:10` |
| `KafkaPilot__Kafka__Properties__<librdkafka name>` | none, e.g. `security.protocol`, `sasl.mechanism`, `sasl.username`, `sasl.password`, `ssl.ca.location` |
| `KafkaPilot__RateLimit__CallsPerMinute` | `120` |
| `KafkaPilot__Database__ConnectionString` | none (history and saved reports disabled) |
| `KafkaPilot__Prometheus__Url` | none (application metrics disabled) |
| `KafkaPilot__Messages__AllowedTopics` | empty: no message can be read. Comma-separated names, `*` wildcard, e.g. `orders-dlq,payments-dlq` |
| `KafkaPilot__Messages__MaxMessages` / `MaxScan` / `MaxValueBytes` | `20` / `1000` / `1024` |
| `KafkaPilot__Authorization__Categories` | `Read,Diagnostics,Messages` |
| `KafkaPilot__Authorization__DeniedTools` | none; comma-separated tool names |
| `KafkaPilot__Writes__AllowedTopics` | empty: no topic can be written. Also enable the `Write` (and `Destructive`) category |
| `KafkaPilot__Writes__ApprovalLifetime` / `MaxProduceBytes` / `MaxPartitions` | `00:15:00` / `65536` / `64` |
| `KafkaPilot__KafkaWrite__*` | like `KafkaPilot__Kafka__*`: a separate Kafka connection for writes (default: reuse the read one) |
| `KafkaPilot__Approvals__Approvers__<name>__Hash` | (Api host) none: approval endpoints answer 503. SHA-256 of an approver key from `--generate-key` |
| `KafkaPilot__Transport` | stdio; `Http` selects the HTTP transport (or pass `--transport http`) |
| `KafkaPilot__Http__Urls` | `http://127.0.0.1:8765` |
| `KafkaPilot__Http__Keys__<name>__Hash` / `__Categories` | none: HTTP needs at least one key. Hash is SHA-256 hex from `--generate-key`; categories optionally narrow the key |
| `KafkaPilot__Http__AllowedHosts` / `AllowedOrigins` | `localhost,127.0.0.1,[::1]` / none (any request with an `Origin` header is refused) |
| `KafkaPilot__Http__AllowPlainHttpOnNonLoopback` | `false` |
| `KafkaPilot__History__Interval` / `__Retention` | `00:00:15` / `7.00:00:00` (collector) |
| `KafkaPilot__Trend__MinSamples` / `__MinSpan` / `__StableRate` | `5` / `00:01:00` / `0.5` offsets per second |
| `KafkaPilot__Diagnostics__*` | rule thresholds, see [rules](docs/rules.md) |

Keep credentials out of source control. SASL PLAIN, SCRAM-SHA-512 and mutual TLS are tested against a real broker; see
[Connecting to a secured cluster](docs/security.md#connecting-to-a-secured-cluster) for settings and the permissions each tool needs.

## Documentation

- [Architecture](docs/architecture.md) and [decision records](docs/adr/README.md)
- [Tools](docs/tools.md), [resources](docs/resources.md), [prompts](docs/prompts.md), [diagnostic rules](docs/rules.md), [application metrics](docs/metrics.md)
- [Lab](docs/lab.md), [failure simulation](docs/failure-simulation.md)
- [Security guide](docs/security.md), [testing guide](docs/testing.md)
- [Research on existing Kafka MCP servers and KIP-1318](docs/research.md), [roadmap](docs/roadmap.md)

## License

Apache License 2.0 ([LICENSE](LICENSE), [NOTICE](NOTICE)). It is the licence of Apache Kafka, of the Confluent Kafka
client libraries and of the official MCP SDKs, and every dependency used here is compatible with it.

Apache Kafka is a trademark of the Apache Software Foundation. KafkaPilot is an independent project; it is not
affiliated with or endorsed by the Apache Software Foundation.

## Test

```bash
dotnet build
dotnet test      # Docker must be running; see docs/testing.md
```
