# 7. Apache License 2.0

Status: accepted

**Context.** The Apache Software Foundation does not require third-party projects that work with Kafka to use any
licence; its rules bind ASF projects and distributors of Apache software under the Apache name. Existing Kafka MCP
servers vary: MIT (mcp-confluent, kafka-sentinel-mcp, a TypeScript server), Apache-2.0 (kafka-mcp) and two with no
licence file. Apache Kafka, Confluent.Kafka, OpenTelemetry, Serilog and xunit are Apache-2.0. The official MCP SDKs
are moving from MIT to Apache-2.0, and the C# SDK package is already Apache-2.0. Other dependencies are MIT
(EF Core, Testcontainers, System.Threading.RateLimiting), the PostgreSQL licence (Npgsql) and BSD-2-Clause
(librdkafka); all are compatible with Apache-2.0.

**Decision.** Apache-2.0, with a NOTICE file. It matches the ecosystem, includes an explicit patent grant, and would
let the code be contributed to Apache Kafka should KIP-1318 or a similar effort want it.

**Consequences.** Grafana is AGPL-3.0; it is run unmodified from its official image and is neither bundled nor
distributed here. This has not had legal review. The name question is separate: see the roadmap.
