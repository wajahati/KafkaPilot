# Architecture decision records

| # | Decision |
|---|---|
| [1](0001-diagnostics-independent-of-mcp.md) | Diagnostic engine is independent of MCP |
| [2](0002-history-collected-by-api-host.md) | History is collected by the Api host, not the MCP server |
| [3](0003-avoid-coordinator-admin-calls.md) | Avoid the coordinator-based admin calls of the Kafka client |
| [4](0004-otlp-push-to-prometheus.md) | Applications push metrics over OTLP to Prometheus |
| [5](0005-findings-without-numeric-confidence.md) | Findings carry a kind and a rationale, not a confidence number |
| [6](0006-unknown-is-never-zero.md) | Unknown offsets and lag are null, never zero |
| [7](0007-apache-2-licence.md) | Apache License 2.0 |
| [8](0008-message-access-safety.md) | Message access is allow-listed, bounded and redacted |
| [9](0009-http-transport-security.md) | The HTTP transport is authenticated, loopback-bound and fails closed |
| [10](0010-writes-need-out-of-band-approval.md) | Writes need out-of-band approval of exactly the requested change |
