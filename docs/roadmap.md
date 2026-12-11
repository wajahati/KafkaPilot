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

## Next

| Item | Notes |
|---|---|
| Remaining read tools | `get_broker_details`, `get_cluster_metrics`, `get_partition_details`, `get_partition_distribution`, `audit_topic_durability`, `get_consumer_assignments`, `get_consumer_offsets`, `run_partition_diagnostics`, `run_topic_diagnostics`, `analyze_rebalance_events`, `analyze_processing_bottlenecks`, `check_replay_readiness` |
| Message tools | `inspect_messages`, `search_messages`, `get_dead_letter_messages`, `analyze_message_failures`, `get_message_metadata`: bounded, redacted, never committing |
| Resources and prompts | cluster metadata and health, topic and group catalogues, latest diagnostics, rules, Kafka operations notes; prompts for lag, cluster health, partition imbalance, message failures, rebalances, durability and incident report |
| Streamable HTTP transport | with authentication, Host validation and per-caller limits |
| Authorization | tool-level and per-cluster permissions; audit records in the database (`audit_logs`) |
| Write operations | create topic, produce, increase partitions, reset offsets, alter config, delete topic: disabled by default, each through an out-of-band approval request (`approval_requests`) |
| Broker metrics | JMX exporter: throughput, ISR shrink and expand, partition size; feeds under-replication and hot-partition rules |
| Traces | OpenTelemetry traces from the demo consumer, to name the slow dependency |
| Rebalance and DLQ evidence | exception type distribution, dead-letter growth, rebalance history |
| TLS and SASL tests | against a secured broker |
| Remove client workarounds | when Confluent.Kafka ships fixes for the three defects in [ADR 3](adr/0003-avoid-coordinator-admin-calls.md) |
| Multiple clusters | per-cluster configuration and permissions |
