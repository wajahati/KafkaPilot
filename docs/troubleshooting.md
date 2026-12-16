# Troubleshooting

Start with the tool's own answer: errors name their reason, and diagnostics list `evidenceGaps` and `missingEvidence`
instead of guessing. To see what the server itself says, run it by hand with `scripts/mcp-smoke.py` and read stderr.

## The client cannot start the server

| Symptom | Cause and fix |
|---|---|
| `dnx` not found | `dnx` ships with the .NET 10 SDK. Install the SDK (a runtime alone is not enough). macOS apps started from the Dock do not read your shell's `PATH`: put the full path from `which dnx` in `command` |
| Server starts, then the client reports a protocol error | Something wrote to stdout. KafkaPilot logs to stderr only. `dnx` prints a signature notice on stdout for packages from a local folder, which Claude Code ignores; use the published folder or Docker with a client that does not |
| Docker: the server runs but cannot reach Kafka | Inside a container `localhost` is the container, and a broker tells clients to reconnect to the address it advertises. The cluster must advertise an address the container can reach. For the lab, join its network: `docker run -i --rm --network kafkapilot_default -e KafkaPilot__Kafka__BootstrapServers=kafka-1:29092,kafka-2:29092,kafka-3:29092 kafkapilot-mcp` |

## A tool answers, but not as expected

| Symptom | Cause and fix |
|---|---|
| `Consumer group '...' was not found` | The id is wrong, or the group has no members and no committed offsets. The server asks the cluster several times before saying so, so this is slower than other answers. Use `list_consumer_groups` for the exact id |
| `Lag history is not configured (no database)` | Set `KafkaPilot__Database__ConnectionString` and run the Api host, which collects history. The MCP server only reads it. Trends need a few minutes of snapshots |
| `Application metrics are not configured (no Prometheus)` | Set `KafkaPilot__Prometheus__Url`, and have the consumer application report its metrics ([application metrics](metrics.md)). No metrics is reported as unknown, never as zero |
| A tool is missing from the list | Write tools appear only when `KafkaPilot__Authorization__Categories` includes `Write` (and `Destructive` for `delete_topic`). Tools can also be hidden with `DeniedTools` |
| Message tools refuse | `KafkaPilot__Messages__AllowedTopics` is empty by default, so no message can be read. List the topics, with `*` as a wildcard |
| A write tool answers `ApprovalRequired` and changes nothing | Working as designed: a human approves it through the Api with a separate approver key, then the same call runs once. See [tools](tools.md#write-operations-and-approvals) |
| `Write operations need the approval database` | Writes keep their approvals in PostgreSQL: set `KafkaPilot__Database__ConnectionString` |
| Calls are refused for making too many calls | The per-caller limit is `KafkaPilot__RateLimit__CallsPerMinute` (default 120) |

## Over HTTP

The server refuses to start without at least one API key (`--generate-key <name>` makes one). It listens on loopback only,
checks `Host` and `Origin`, and refuses plain HTTP on other addresses unless you put it behind a TLS proxy and say so.
Details and every setting: [security guide](security.md).

## A secured cluster

SASL and TLS settings are passed to librdkafka as `KafkaPilot__Kafka__Properties__<name>`. Failures name their reason
(authentication, authorization, TLS). Which Kafka permission each tool needs is in
[Connecting to a secured cluster](security.md#connecting-to-a-secured-cluster).

## Still stuck

Open an [issue](https://github.com/wajahati/KafkaPilot/issues/new/choose) with the tool, its arguments, its output and your
Kafka version. Do not paste credentials or message content.
