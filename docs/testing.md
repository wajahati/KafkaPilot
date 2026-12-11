# Testing guide

```bash
dotnet test                                  # everything except the end-to-end test
KAFKAPILOT_E2E=1 dotnet test --project tests/KafkaPilot.Tests.EndToEnd
```

Docker must be running for the integration and MCP tests: they start real Kafka, PostgreSQL and Prometheus
containers with Testcontainers (about 1.5 GB of memory on top of anything already running).

| Project | What it covers | Needs |
|---|---|---|
| `KafkaPilot.Tests.Unit` | lag classification, trends, assignment decoding, all ten rules, engine, evidence collector, incident report, cluster analysis, durability audit, authorization policy, argument sanitiser, message redaction and the topic allow-list | nothing |
| `KafkaPilot.Tests.Integration` | the approval store (including ten callers racing for one approval) and the Kafka writer (create, produce, partitions, config, delete, offset commits, timestamp lookup) against real PostgreSQL and Kafka, and the Kafka reader against a real broker (topics, groups, offsets, lag, no auto-created topics, live member assignments, new-protocol groups, unreachable brokers), PostgreSQL persistence and retention, the collector, Prometheus queries fed by the real exporter | Docker |
| `KafkaPilot.Tests.Mcp` | the real server process over stdio and over HTTP (real sockets: authentication, Host and Origin checks, per-key authorization, per-caller limits, unsafe-configuration refusals, key generation): discovery and invocation of every tool, resource and prompt, annotations, validation errors, rate limiting, prompts naming only real tools, the whole write flow (nothing changes before approval, approvals run once and only for the exact parameters, limits, allow-lists, expiry, audit), and the read-only regression (no tool changes offsets, group state or the group list) | Docker |
| `KafkaPilot.Tests.EndToEnd` | the Docker lab: normal traffic, a slow consumer, detection from real evidence, an incident report, recovery, and the backlog draining | `KAFKAPILOT_E2E=1`, Docker, about 4 GB; about 1 minute when the lab is already running, up to 10 when it must be built |

## Notes

- **Unit tests use fakes only where the code under test talks to ports** (the evidence collector). Anything that
  claims to work with Kafka, PostgreSQL, Prometheus or MCP is tested against the real thing.
- **Linux catches more than macOS.** Three defects in the Kafka client library kill the process through memory
  corruption. glibc detects some of them reliably and macOS may not, so the CI run on Linux is the real guard. The
  tests for unreachable brokers exist for that reason.
- **TLS and SASL** are not tested.
- **The end-to-end test resets the lab** (consumer delay, failure rate, traffic) when it finishes, even on failure.
