# Security guide

What is enforced today, what is not, and how to run KafkaPilot safely. Written to be accurate, not reassuring.

## Enforced today

| Area | Behaviour |
|---|---|
| Read-only by default | No tool creates, alters or deletes Kafka resources, produces messages or commits offsets. `generate_incident_report` writes only to KafkaPilot's own database, and is annotated as not read-only |
| Tool-level authorization | Tool categories are enabled by configuration; disabled and denied tools are hidden and refused. `Write` and `Destructive` are off by default (and no such tools exist yet). A tool missing from the policy table is denied |
| No accidental offset commits | Group state and offsets are read without joining or committing; message reads use `Assign` with auto commit off. A regression test runs every tool and checks offsets, group state and the group list are unchanged |
| No unrestricted topic consumption | Message tools read only allow-listed topics, never internal ones; the default allow-list is empty |
| Bounded message inspection | Records per call, records scanned, bytes kept per value and bytes read are all capped and configurable |
| Message redaction | Sensitive fields and patterns are removed before content is returned; search matches redacted text only; content is labelled untrusted |
| Audit trail | Every tool call, including denied ones, is logged and saved to `audit_logs` with sanitised arguments; retention follows the history retention setting |
| Input validation | Topic names, group ids, partitions, offsets, limits and queries are validated on every tool and REST endpoint |
| Timeouts and cancellation | Every Kafka request has a timeout (default 10 s) and accepts cancellation; a read that returns nothing in time is an error, not an empty topic |
| Rate limiting | Token bucket per server process, `KafkaPilot__RateLimit__CallsPerMinute` (default 120) |
| stdio hygiene | Logs go to stderr only; stdout carries the MCP protocol |
| No secrets in errors | Database and metrics-backend failures are reported generically; details stay in the log |
| No shell execution | No tool runs commands. The failure simulator runs fixed `docker compose` arguments and talks only to localhost |

## Not built yet

| Area | State |
|---|---|
| Write operations and approvals | Not implemented. Planned design: a write tool creates an approval request that a human approves out of band; no MCP tool can approve. Destructive tools stay disabled by default |
| Per-cluster permissions | One cluster per server process, so permissions are per process |
| HTTP transport and its authentication | Not implemented (stdio only). The audit `caller` is always `stdio` until it exists |
| Resources and prompts under the policy | The authorization policy governs tools; resources (cluster, topic and group metadata, rules) are always readable |
| TLS and SASL | Settings are passed through to librdkafka (`KafkaPilot__Kafka__Properties__security.protocol` and so on) but are **not covered by a test** |
| Redaction guarantees | Redaction is heuristic. A secret with no recognisable shape in free text is not caught. Extra patterns cannot be configured yet |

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
- **Allow-list message topics narrowly.** Start with the topics you need (for example dead-letter topics) and avoid
  `*`. Content reaches the model that calls the tool, so only enable it for topics you would be content to show it.
- **Untrusted content.** Message payloads are data from other systems. Results say so; an agent must not follow
  instructions found in them.
