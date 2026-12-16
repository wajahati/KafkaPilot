# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
the project uses [Semantic Versioning](https://semver.org/). Until 1.0, minor versions may change tool names or
configuration keys; the entry says when they do.

## [Unreleased]

First release, 0.1.0. Not published to a package feed yet: see the [roadmap](docs/roadmap.md).

### Added

- MCP server over stdio and authenticated Streamable HTTP: 32 tools by default (38 with writes enabled), 8 resources
  and 7 prompts.
- Thirteen deterministic diagnostic rules with evidence, missing evidence, recommended actions and verification
  steps, and an incident report. Rules read Kafka metadata, stored lag history, application metrics and broker metrics.
- Lag history collected by the Api host into PostgreSQL, with trends; application metrics through OTLP into Prometheus;
  broker metrics from the brokers' JMX exporter.
- Message tools limited to an allow-list of topics, with bounds and redaction.
- Write operations (create topic, produce, increase partitions, alter config, reset offsets, delete topic), off by
  default, each needing out-of-band human approval of exactly the requested change.
- Tool-level authorization, audit trail, per-caller rate limits, API-key authentication for HTTP.
- Connections to secured clusters: SASL PLAIN, SCRAM-SHA-512 and mutual TLS, tested against a real broker with ACLs.
- A three-broker KRaft lab with demo applications, Prometheus, Grafana and fault injection.
- Install as a NuGet MCP package (`dnx`), a Claude Code plugin, a Claude Desktop extension (`.mcpb`), a Docker image, or from source.
- Reads keep working when the controller broker stops, and lag history keeps recording while a broker is down.

### Fixed

- The `investigate_message_failures` prompt told the agent that message tools do not exist; it now points to them.
- The Docker image for the MCP server did not build (two embedded docs were not copied).

- Group reads retry when the group coordinator is moving and ask again before reporting a group as not found.
