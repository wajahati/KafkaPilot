# Security guide

What is enforced today, what is not, and how to run KafkaPilot safely. Written to be accurate, not reassuring.

## Enforced today

| Area | Behaviour |
|---|---|
| Read-only by default | Write tools are hidden and refused unless their category is enabled. Reading never creates, alters or deletes Kafka resources, produces messages or commits offsets. `generate_incident_report` writes only to KafkaPilot's own database, and is annotated as not read-only |
| Writes need a human | Every write is two steps: the first call only records a request; a human approves it through the Api with a separate approver key; the second call must repeat exactly the approved parameters and runs once. Requesters cannot approve their own requests, approvals expire, and an approval cannot be used twice, even concurrently. See [tools](tools.md#write-operations-and-approvals) |
| Writes are narrow | Write tools touch only topics on `Writes:AllowedTopics`, never internal topics; config keys are allow-listed; sizes and partition counts are capped; offsets move only for groups shown to be inactive; deletion needs the `Destructive` category and the topic name repeated |
| Tool-level authorization | Tool categories are enabled by configuration; disabled and denied tools are hidden and refused. `Write` and `Destructive` are off by default (and no such tools exist yet). A tool missing from the policy table is denied |
| No accidental offset commits | Group state and offsets are read without joining or committing; message reads use `Assign` with auto commit off. A regression test runs every tool and checks offsets, group state and the group list are unchanged |
| No unrestricted topic consumption | Message tools read only allow-listed topics, never internal ones; the default allow-list is empty |
| Bounded message inspection | Records per call, records scanned, bytes kept per value and bytes read are all capped and configurable |
| Message redaction | Sensitive fields and patterns are removed before content is returned; search matches redacted text only; content is labelled untrusted |
| Audit trail | Every tool call, including denied ones, is logged and saved to `audit_logs` with sanitised arguments and the caller (`stdio`, or the API key name); retention follows the history retention setting |
| HTTP authentication | Bearer API keys, stored only as SHA-256 hashes, compared in constant time. No keys: the HTTP transport refuses to start. Unauthenticated requests get 401 with a `Bearer` challenge. `/health` is open and reveals nothing |
| Per-key authorization | A key can be limited to some tool categories. It can only narrow the global policy, never widen it; the tool list and the call check both honour it |
| DNS rebinding and cross-site requests | `Host` must be on `AllowedHosts` (default loopback names); any request carrying an `Origin` header is refused unless the origin is on `AllowedOrigins` |
| Safe binding | Loopback by default. Plain HTTP on any other address is refused at startup unless explicitly allowed for use behind a TLS-terminating proxy; https listeners use the standard Kestrel certificate configuration |
| Input validation | Topic names, group ids, partitions, offsets, limits and queries are validated on every tool and REST endpoint |
| Timeouts and cancellation | Every Kafka request has a timeout (default 10 s) and accepts cancellation; a read that returns nothing in time is an error, not an empty topic |
| Rate limiting | Token bucket per caller (the API key name over HTTP), `KafkaPilot__RateLimit__CallsPerMinute` (default 120); one caller cannot use up another's allowance |
| stdio hygiene | Logs go to stderr only; stdout carries the MCP protocol |
| No secrets in errors | Database and metrics-backend failures are reported generically; details stay in the log |
| No shell execution | No tool runs commands. The failure simulator runs fixed `docker compose` arguments and talks only to localhost |

## Not built yet

| Area | State |
|---|---|
| Approval workflow tooling | Approval is by REST calls to the Api (no UI, no notification, no multi-person approval, no approver roles); approvers are static keys like the HTTP keys |
| Per-cluster permissions | One cluster per server process, so permissions are per process |
| OAuth and key management | HTTP uses static API keys. There is no OAuth, key rotation tooling, expiry, or throttling of failed authentications (keys are 256 random bits, so guessing is not practical, but repeated attempts are only logged) |
| TLS inside the server | The server does not terminate TLS on its own beyond Kestrel's standard configuration; the documented setup is loopback, or a proxy that terminates TLS |
| Resources and prompts under the policy | The authorization policy governs tools; resources (cluster, topic and group metadata, rules) are readable by any authenticated caller |
| TLS and SASL to Kafka | Settings are passed through to librdkafka (`KafkaPilot__Kafka__Properties__security.protocol` and so on) but are **not covered by a test** |
| Redaction guarantees | Redaction is heuristic. A secret with no recognisable shape in free text is not caught. Extra patterns cannot be configured yet |

## Running it safely

- **Least privilege.** Use a Kafka principal that has only `Describe` on the cluster, on the topics, and on consumer
  groups, plus `DescribeConfigs` on topics. Reading committed offsets needs `Describe` on each inspected group.
  A principal without these will see errors rather than data.
- **Secrets.** Pass credentials through environment variables or your client's secret store. Do not put them in
  files under source control. The lab's PostgreSQL password `kafkapilot` is a lab default; override
  `POSTGRES_PASSWORD` for anything else.
- **Keep approver keys away from agents.** The safety of writes rests on the approver being a different party from the
  agent. An agent that can read the approver key, or the database, can approve its own requests. Use a separate Kafka
  principal (`KafkaPilot__KafkaWrite__*`) with only the permissions the allowed topics need.
- **Treat API keys like passwords.** Give each client its own key (a leaked key can then be removed alone), limit it with
  `Categories`, and keep the printed key out of source control. Only the hash belongs in configuration.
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
