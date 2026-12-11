# Security guide

What is enforced today, what is not, and how to run KafkaPilot safely. Written to be accurate, not reassuring.

## Enforced today

| Area | Behaviour |
|---|---|
| Read-only by default | No tool creates, alters or deletes Kafka resources, produces messages or commits offsets. `generate_incident_report` writes only to KafkaPilot's own database, and is annotated as not read-only |
| No accidental offset commits | Group state and offsets are read without joining or committing. A regression test runs every tool and checks offsets, group state and the group list are unchanged |
| Input validation | Topic names and group ids are validated on every tool and REST endpoint; numeric windows are bounded |
| Timeouts and cancellation | Every Kafka request has a timeout (default 10 s) and accepts cancellation |
| Rate limiting | Token bucket per server process, `KafkaPilot__RateLimit__CallsPerMinute` (default 120) |
| Audit logging | Every tool call is logged with tool, arguments, outcome and duration |
| stdio hygiene | Logs go to stderr only; stdout carries the MCP protocol |
| No secrets in errors | Database and metrics-backend failures are reported generically; details stay in the log |
| No shell execution | No tool runs commands. The failure simulator runs fixed `docker compose` arguments and talks only to localhost |

## Not built yet

| Area | State |
|---|---|
| Write operations and approvals | Not implemented. Planned design: a write tool creates an approval request that a human approves out of band; no MCP tool can approve. Destructive tools stay disabled by default |
| Tool-level and per-cluster authorization | Not implemented. One cluster per server process; every tool is available to every caller |
| HTTP transport and its authentication | Not implemented (stdio only) |
| Audit records in the database | Only the log (stderr) exists; the `audit_logs` table is not created yet |
| Message inspection and redaction | Not implemented, so no message content is ever read or returned |
| TLS and SASL | Settings are passed through to librdkafka (`KafkaPilot__Kafka__Properties__security.protocol` and so on) but are **not covered by a test** |

## Running it safely

- **Least privilege.** Use a Kafka principal that has only `Describe` on the cluster, on the topics, and on consumer
  groups, plus `DescribeConfigs` on topics. Reading committed offsets needs `Describe` on each inspected group.
  A principal without these will see errors rather than data.
- **Secrets.** Pass credentials through environment variables or your client's secret store. Do not put them in
  files under source control. The lab's PostgreSQL password `kafkapilot` is a lab default; override
  `POSTGRES_PASSWORD` for anything else.
- **The Api is for development.** Its `/diagnostics` endpoints have no authentication. Keep them on localhost, as the
  lab's Docker configuration does. The lab also uses plaintext Kafka listeners and anonymous Grafana; it is not a
  production setup.
- **Demo applications.** The demo producer and consumer expose unauthenticated settings endpoints. They exist for
  fault injection against the lab only.
- **The failure simulator is for the lab only.** It uses fixed localhost addresses and the lab's Docker Compose
  project, so it cannot reach other clusters, but it stops containers and changes settings: do not adapt it for
  anything else.
- **Untrusted content.** When message inspection is added, message payloads will be treated as untrusted data and
  redacted; an agent must not follow instructions found in them.
