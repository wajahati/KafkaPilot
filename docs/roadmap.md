# Roadmap

## First release (this version)

Three-broker lab, MCP server over stdio, cluster health, topics, consumer groups, per-partition lag with honest
unknowns, stored lag history and trends, application metrics, ten deterministic rules, incident reports, fault
injection, automated tests including an end-to-end test, CI.

## Before making the repository public

| Item | Notes |
|---|---|
| Decide on the project name | The Apache Software Foundation's trademark FAQ says its project names may not be used in "the primary or secondary branding of any third party product" and lists "confusingly similar software product names" as likely infringement. "KafkaPilot" contains "Kafka". The FAQ does not say whether bare "Kafka" is itself a registered mark, and I could not verify how the ASF treats this name. Options: rename, or ask trademarks@apache.org. Descriptive use such as "for Apache Kafka" with an attribution is the pattern the ASF describes as acceptable |
| Licence | Apache-2.0, added. Grafana (AGPL-3.0) is only pulled as an unmodified Docker image by the lab and is not bundled or modified; this has not been legally reviewed |

## Added after the first release

Remaining read tools (broker details, cluster metrics, partition details and distribution, topic durability audit,
consumer assignments and offsets, topic and partition diagnostics, rebalance, bottleneck and replay checks), eight MCP
resources and seven prompts.

## Next

| Item | Notes |
|---|---|
| Message tools | `inspect_messages`, `search_messages`, `get_dead_letter_messages`, `analyze_message_failures`, `get_message_metadata`: bounded, redacted, never committing |
| Streamable HTTP transport | with authentication, Host validation and per-caller limits |
| Authorization | tool-level and per-cluster permissions; audit records in the database (`audit_logs`) |
| Write operations | create topic, produce, increase partitions, reset offsets, alter config, delete topic: disabled by default, each through an out-of-band approval request (`approval_requests`) |
| Broker metrics | JMX exporter: throughput, ISR shrink and expand, partition size; feeds under-replication and hot-partition rules and `get_cluster_metrics` |
| Traces | OpenTelemetry traces from the demo consumer, to name the slow dependency |
| Rebalance and DLQ evidence | exception type distribution, dead-letter growth, rebalance history |
| TLS and SASL tests | against a secured broker |
| Remove client workarounds | when Confluent.Kafka ships fixes for the three defects in [ADR 3](adr/0003-avoid-coordinator-admin-calls.md) |
| Multiple clusters | per-cluster configuration and permissions |
