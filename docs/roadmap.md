# Roadmap

## First release (this version)

Three-broker lab, MCP server over stdio, cluster health, topics, consumer groups, per-partition lag with honest
unknowns, stored lag history and trends, application metrics, ten deterministic rules, incident reports, fault
injection, automated tests including an end-to-end test, CI.

## Before making the repository public

| Item | Notes |
|---|---|
| Decide on the project name | Two ASF sources differ. The ASF trademark FAQ says its project names may not be used in "the primary or secondary branding of any third party product" and lists "confusingly similar software product names" as likely infringement. The Kafka project's own page (https://kafka.apache.org/community/trademark/) says the name of a third-party "non-Java client or connector" may include the Kafka trademark if it causes no confusion and implies no endorsement, and requires the disclaimer "KAFKA is a registered trademark of The Apache Software Foundation and has been licensed for use by [3rd party name]. [3rd party name] has no affiliation with and is not endorsed by The Apache Software Foundation." Whether an MCP diagnostics server counts as a "client or connector" is not answered by either page. Ask `trademarks@apache.org` with the exact name before going public, then add the disclaimer if approved, or rename and use "for Apache Kafka" in descriptions only. The disclaimer is deliberately not in the README yet because it says the mark "has been licensed" to this project |
| Licence | Apache-2.0, added. Grafana (AGPL-3.0) is only pulled as an unmodified Docker image by the lab and is not bundled or modified; this has not been legally reviewed |
| Private vulnerability reporting | [SECURITY.md](../SECURITY.md) and the [Code of Conduct](../CODE_OF_CONDUCT.md) send reports to GitHub's private report form. Turn it on in the repository settings (Code security) first; it is not enabled today |
| List the plugin | Submit the Claude Code plugin at claude.ai/directory/manage (the `claude-plugins-official` repository no longer takes pull requests). Needs the repository public, a square PNG icon, and the NuGet package published first, since the plugin starts it. Until then it installs from this repository's marketplace |
| Publish the packages | NuGet (`KafkaPilot.McpServer` was free when checked), a GitHub release with the four `.mcpb` files, and the MCP registry. Steps in [packaging](packaging.md). Install the extension in Claude Desktop by hand first: that has not been tested |

## Added after the first release

Remaining read tools (broker details, cluster metrics, partition details and distribution, topic durability audit,
consumer assignments and offsets, topic and partition diagnostics, rebalance, bottleneck and replay checks), eight MCP
resources and seven prompts, message tools (inspect, search, dead letters, failure analysis, metadata) with topic
allow-list, bounds and redaction, tool-level authorization and an audit trail in the database, write operations (create topic, produce, increase partitions, alter config, reset offsets, delete topic) behind a human
approval flow with a separate approver key, and the Streamable HTTP transport with API-key
authentication, per-key authorization, Host and Origin checks, and per-caller rate limits, and tests against a
TLS and SASL broker that enforces ACLs (which also made connection and permission failures name their reason).

Dead-letter growth (a thirteenth rule, `DeadLettersAccumulating`): records added to a `<topic>-dlq` topic in the window,
from offsets and record timestamps, without reading any message. The dead-letter topic is found by name, since Kafka keeps
no link between the two.

Ways to install: a NuGet MCP package run with `dnx`, a Claude Code plugin that starts it, a Claude Desktop extension (`.mcpb`) per platform, and a Docker image
(the image did not build before: the embedded docs were not copied). Each is started over MCP stdio by CI. The
`investigate_message_failures` prompt now sends the agent to the message tools instead of saying they do not exist. Contributor
files: contributing guide, code of conduct, security policy, changelog, issue and pull request templates, Dependabot.

Broker metrics from the brokers' JMX exporter (throughput, ISR shrinks and expands, under-replicated and under-min-ISR
partitions, partition sizes), with two more rules, `IsrChurn` and `PartitionSizeSkew`, and broker counters as evidence on
`UnderReplicatedPartitions`. Cluster reads also keep working when the controller broker stops: `DescribeCluster` waits
3 seconds for the controller, then falls back to the broker list from metadata.

Lag history keeps recording while a broker is down. Group calls go through a short-lived admin client, and the collector
falls back to the groups it saw last time when listing fails; a group created during an outage is recorded after it.
Checked in the lab with one broker stopped for 60 seconds, and covered by an opt-in end-to-end test.

The controller fallback has a regression test (opt-in, in the lab): it pauses the broker the client routes DescribeCluster to and
fails if the call waits the full request timeout.

## Next

| Item | Notes |
|---|---|
| OAuth for HTTP | instead of static API keys; key rotation and expiry |
| Per-cluster permissions | with multiple clusters |
| Approval workflow | a UI or chat integration for approvers, notifications, multi-person approval, approver roles |
| Traces | OpenTelemetry traces from the demo consumer, to name the slow dependency |
| Rebalance history | Kafka keeps none and the group listing gives no generation id; today only application metrics count rebalances |
| Remove client workarounds | when Confluent.Kafka ships fixes for the three defects in [ADR 3](adr/0003-avoid-coordinator-admin-calls.md) |
| Multiple clusters | per-cluster configuration and permissions |
| More Kafka authentication | Kerberos, OAUTHBEARER/OIDC, AWS MSK IAM: untested today |
| Retarget .NET 11 | all projects, EF Core, the Npgsql provider, hosting packages, `dotnet-ef` and the Docker base images move together. .NET 10 is the LTS release, so there is no hurry; Dependabot ignores their major updates until then |
| Extension settings for secured clusters | the Claude Desktop form covers plaintext clusters only; SASL and TLS need JSON configuration |
