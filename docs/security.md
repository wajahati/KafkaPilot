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
| Other Kafka authentication | SASL PLAIN, SCRAM-SHA-512 and mutual TLS are tested against a real broker (below). Kerberos (GSSAPI), OAUTHBEARER/OIDC, AWS MSK IAM, SCRAM-SHA-256, encrypted private keys, certificate revocation and managed-service quirks (Confluent Cloud, MSK) are passed to librdkafka but **not tested** |
| Redaction guarantees | Redaction is heuristic. A secret with no recognisable shape in free text is not caught. Extra patterns cannot be configured yet |

## Connecting to a secured cluster

Security settings are passed straight to librdkafka as `KafkaPilot__Kafka__Properties__<name>`; the write connection
takes the same under `KafkaPilot__KafkaWrite__Properties__<name>`. Every client the server creates (admin, group
inspection, message reading, writing) uses them.

| Setup | Settings |
|---|---|
| SASL over TLS | `security.protocol=SASL_SSL`, `sasl.mechanism=PLAIN` or `SCRAM-SHA-512`, `sasl.username`, `sasl.password`, `ssl.ca.location=<PEM file of the authority that signed the brokers' certificates>` |
| Mutual TLS | `security.protocol=SSL`, `ssl.ca.location`, `ssl.certificate.location`, `ssl.key.location` (PEM files) |

```bash
export KafkaPilot__Kafka__BootstrapServers=broker1.example.com:9093
export KafkaPilot__Kafka__Properties__security.protocol=SASL_SSL
export KafkaPilot__Kafka__Properties__sasl.mechanism=SCRAM-SHA-512
export KafkaPilot__Kafka__Properties__sasl.username=kafkapilot
export KafkaPilot__Kafka__Properties__sasl.password="$(cat /run/secrets/kafkapilot-password)"
export KafkaPilot__Kafka__Properties__ssl.ca.location=/etc/ssl/kafka-ca.pem
```

Do not use `SASL_PLAINTEXT` with PLAIN: the password crosses the network in clear. Certificate and hostname checking
stay on; `ssl.endpoint.identification.algorithm=none` switches the hostname check off and is for throwaway tests only.

**Tested against a real broker** (SASL_SSL with PLAIN and SCRAM-SHA-512, a listener that requires client certificates,
a certificate valid only for `localhost`, ACLs enforced; run on every build): every read path and every write path
works; a wrong password, an unknown user, the wrong mechanism, a certificate from an unknown authority, a name that
is not on the certificate, a missing client certificate and a plaintext client are all refused within the request
timeout. The refusal names the reason, for example `Local: Timed out (...: SASL authentication error: Authentication failed: Invalid username or password)` or
`(...: SSL handshake failed: ...certificate verify failed...)`, because librdkafka reports the reason separately from the timeout and
KafkaPilot joins the two. In the logs and errors the tests capture, passwords never appear. The one refusal that gives no reason is a
plaintext client on a TLS port: the broker just closes the connection.

**Permissions** (verified with a principal that has exactly these):

| Tool group | Kafka permission needed |
|---|---|
| cluster, brokers, topics, partitions, offsets | `Describe` on the topics (a topic the principal may not describe is invisible) |
| topic configuration | `DescribeConfigs` on the topic |
| consumer groups, committed offsets and lag | `Describe` on the group, and `Describe` on its topics |
| message tools | `Read` on the topic |
| `produce_message` | `Write` and `Describe` on the topic. No cluster permission is needed on Kafka 4.4 |
| `reset_consumer_offsets` | `Read` on the group. `Describe` alone is refused with "Group authorization failed". Kafka's documentation also asks for `Read` on the topic; only the group part was exercised |
| `create_topic`, `increase_partitions`, `alter_topic_config`, `delete_topic` | refused for a principal without the matching permission; the permissions themselves were exercised only with a super user |

**What a principal without permission sees.** Kafka does not say "not allowed" when it hides something. A principal
with no permissions sees a cluster with no topics and no consumer groups, and a lookup by name answers "not found".
KafkaPilot cannot tell an empty cluster from a hidden one, so it never turns a hidden group or topic into zero lag:
the lookup fails with "was not found on the cluster, or the Kafka user is not allowed to see it". If the lists are
unexpectedly empty, check the principal's ACLs first.

## Running it safely

- **Least privilege.** Give the Kafka principal only what the tools need; the table in
  [Connecting to a secured cluster](#connecting-to-a-secured-cluster) lists it, verified against a broker that enforces ACLs.
  A principal without them sees a smaller cluster, not an error, which is why the tools say so when a lookup by name fails.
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
