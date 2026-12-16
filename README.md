# KafkaPilot

[![CI](https://github.com/wajahati/KafkaPilot/actions/workflows/ci.yml/badge.svg)](https://github.com/wajahati/KafkaPilot/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![.NET 10](https://img.shields.io/badge/.NET-10-512bd4.svg)](https://dotnet.microsoft.com/)

An MCP server that lets an AI agent investigate Apache Kafka problems with evidence. Thirteen deterministic
diagnostic rules, written in C#, turn Kafka metadata, stored lag history and application metrics into findings
with evidence, missing evidence, recommended actions and verification steps, and into an incident report. The model
asks questions and explains; it does not calculate or invent metrics.

**Status: first release (0.1.0, not on a package feed yet):** 32 tools (38 with writes enabled), 8 resources and 7 prompts
over stdio or authenticated Streamable HTTP, with tool-level authorization, an audit trail, and allow-listed, redacted
message access. Write operations exist but are off by default and need human approval. See the [roadmap](docs/roadmap.md).

## Ask it things like

- *"Why is the order-processing consumer group lagging?"*
- *"Is the cluster healthy? Anything under-replicated?"*
- *"Which partition is the hot one, and is it a hot key or a slow consumer?"*
- *"Can order-processing still replay from where it stopped, or will retention delete the records first?"*
- *"Write an incident report for payment-processing."*

When it cannot know something it says so: no metrics is reported as unknown, never as zero, and a finding names the
evidence that would settle what is still open.

## Quick start (the lab)

Needs the .NET 10 SDK and Docker (Docker Desktop set to 6 GB or more).

```bash
./scripts/lab-up.sh                                              # Kafka x3, PostgreSQL, Prometheus, Grafana, demo apps
dotnet publish src/KafkaPilot.McpServer -c Release -o artifacts/mcp
claude mcp add kafkapilot \
  -e "KafkaPilot__Database__ConnectionString=Host=localhost;Database=kafkapilot;Username=kafkapilot;Password=kafkapilot" \
  -e "KafkaPilot__Prometheus__Url=http://localhost:9090" \
  -e "KafkaPilot__Messages__AllowedTopics=orders-dlq,payments-dlq,notifications-dlq" \
  -- dotnet "$PWD/artifacts/mcp/KafkaPilot.McpServer.dll"
```

Then ask Claude Code *"Run diagnostics for the order-processing consumer group."* The lab uses plaintext listeners and
default passwords on 127.0.0.1; it is not a production setup ([lab guide](docs/lab.md)). Stop it with
`./scripts/lab-down.sh`. To break something and watch KafkaPilot find it, see [Investigate a simulated incident](#investigate-a-simulated-incident).

## Install

KafkaPilot is one server that speaks MCP over stdio (or HTTP). Pick how to run it; every way takes the same settings
([Configuration](#configuration)). Point `KafkaPilot__Kafka__BootstrapServers` at your cluster. Only the Kafka address is
required: without PostgreSQL and Prometheus the server still works, and history and application metrics are reported as
evidence gaps.

| Way | You need | Best for |
|---|---|---|
| [Claude Desktop extension (`.mcpb`)](#claude-desktop-extension) | nothing else | Claude Desktop users: one file, a form for the settings |
| [Claude Code plugin](#claude-code-plugin) | .NET 10 SDK | Claude Code users: two commands, a prompt for the settings |
| [`dnx` (NuGet package)](#dnx-nuget-package) | .NET 10 SDK | Claude Code, VS Code and other clients that launch a command, like `npx` or `uvx` |
| [Docker](#docker) | Docker | keeping the server out of your machine |
| [From source](#from-source) | .NET 10 SDK | development and the lab |

None of these is on a public feed yet (nuget.org, a release page): the repository is private while the project name is
settled ([roadmap](docs/roadmap.md#before-making-the-repository-public)). Today you build the file once with the commands
below and point your client at it. [Packaging](docs/packaging.md) says what has and has not been tested.

### Claude Desktop extension

```bash
scripts/pack-mcpb.sh osx-arm64        # or osx-x64, linux-x64, win-x64; writes artifacts/mcpb/kafkapilot-<version>-<rid>.mcpb
```

Open Claude Desktop, go to **Settings → Extensions**, and drag the `.mcpb` file in (or double-click it). Claude Desktop
shows a form: the Kafka bootstrap servers, and optionally a PostgreSQL connection string, a Prometheus URL and the topics
whose messages Claude may read. The form covers plaintext clusters; for SASL or TLS use a JSON configuration (below).
The bundle carries its own .NET runtime, about 50 MB. The server inside it has been run and checked, but installing the
bundle in Claude Desktop itself has not been tested yet.

### Claude Code plugin

The repository is also a Claude Code plugin marketplace. The plugin holds no code: it starts the NuGet package below.

```text
/plugin marketplace add wajahati/KafkaPilot
/plugin install kafkapilot@kafkapilot
```

Claude Code asks for the Kafka address (and optionally PostgreSQL, Prometheus and message topics); change them later in
`/config`. Until the package is published, set "NuGet feed or folder" to the folder you packed into (next section).
Installing it this way, configuring it and calling a tool has been tested from a local checkout; adding the marketplace from GitHub
has not, because the repository is private for now. [Details](plugins/kafkapilot/README.md).

### `dnx` (NuGet package)

`dnx` ships with the .NET 10 SDK and runs an MCP server from a NuGet package, the way `npx` does for npm.

```bash
dotnet pack src/KafkaPilot.McpServer -c Release -o artifacts/nupkg
claude mcp add kafkapilot \
  -e "KafkaPilot__Kafka__BootstrapServers=broker-1:9092,broker-2:9092" \
  -- dnx KafkaPilot.McpServer@0.1.0 --source "$PWD/artifacts/nupkg" --yes
```

Once the package is published the command is `dnx KafkaPilot.McpServer@0.1.0 --yes`, without `--source`. Claude Code
starting the server this way, and calling a tool, has been tested.

### Docker

```bash
docker build --build-arg PROJECT=KafkaPilot.McpServer -t kafkapilot-mcp .
claude mcp add kafkapilot \
  -- docker run -i --rm -e KafkaPilot__Kafka__BootstrapServers=broker-1:9092 kafkapilot-mcp
```

Inside a container `localhost` is the container, and a broker tells clients to reconnect to the address it advertises, so
the cluster must advertise one the container can reach ([troubleshooting](docs/troubleshooting.md)). Keep `-i`; the
protocol runs over stdin.

### From source

```bash
dotnet publish src/KafkaPilot.McpServer -c Release -o artifacts/mcp
dotnet "$PWD/artifacts/mcp/KafkaPilot.McpServer.dll"      # the server; a client normally starts it
```

## Connect a client

Claude Code: the `claude mcp add` commands above. Check it with `claude mcp list`.

Claude Desktop and other clients configured with JSON use the same command and arguments. Use absolute paths.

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

For `dnx`, use `"command": "dnx"` and `"args": ["KafkaPilot.McpServer@0.1.0", "--source", "/absolute/path/to/artifacts/nupkg", "--yes"]`.
The password above is the lab default. Claude Code is the only client tested end to end; others should work the same way,
and an issue saying otherwise is welcome. Any problem starting the server: [troubleshooting](docs/troubleshooting.md).

To check a build without a client: `python3 scripts/mcp-smoke.py --tool get_cluster_health -- <the server command>`.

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

## Safe by default

- Reading never creates, alters or deletes anything, produces messages, or commits offsets.
- Write and destructive tools are hidden until enabled, then need a human to approve exactly the requested change,
  once, with a key the agent does not have.
- Message content is readable only for topics you list, bounded, redacted and returned as untrusted data.
- Credentials and payloads are not logged or stored. The server's stdout carries only the protocol.

What is enforced, and what is not built yet, is in the [security guide](docs/security.md).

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
- [Security guide](docs/security.md), [testing guide](docs/testing.md), [troubleshooting](docs/troubleshooting.md), [packaging and releases](docs/packaging.md)
- [Research on existing Kafka MCP servers and KIP-1318](docs/research.md), [roadmap](docs/roadmap.md)

## Contributing

Bug reports, wrong diagnoses, rule ideas and docs fixes are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup,
the design rules every change must keep, and how to add a rule or a tool. Please follow the
[Code of Conduct](CODE_OF_CONDUCT.md). Report security problems privately: [SECURITY.md](SECURITY.md). Changes are listed in
the [changelog](CHANGELOG.md).

```bash
dotnet build
dotnet test      # Docker must be running; see docs/testing.md
```

## License

Apache License 2.0 ([LICENSE](LICENSE), [NOTICE](NOTICE)). It is the licence of Apache Kafka, of the Confluent Kafka
client libraries and of the official MCP SDKs, and every dependency used here is compatible with it.

Apache Kafka is a trademark of the Apache Software Foundation. KafkaPilot is an independent project; it is not
affiliated with or endorsed by the Apache Software Foundation.
