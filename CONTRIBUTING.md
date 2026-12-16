# Contributing to KafkaPilot

Thanks for helping. KafkaPilot is a small project with strict rules about what it may claim, so most review comments are
about evidence, not style. Read [Design rules](#design-rules) before you write code.

By taking part you agree to the [Code of Conduct](CODE_OF_CONDUCT.md). Security problems go through
[SECURITY.md](SECURITY.md), not public issues.

## Ways to help

- **Report a bug or a wrong diagnosis.** A finding that blames the wrong thing is a bug. Include the tool output.
- **Propose a rule.** Say what real Kafka failure it catches, which measurements prove it, and what would make it wrong.
- **Try it against your cluster** and tell us what the evidence gaps were. Authentication and TLS combinations that are
  untested today are listed in the [roadmap](docs/roadmap.md).
- **Improve the docs.** Anything that cost you ten minutes is worth a sentence.

For anything larger than a bug fix, open an issue first so the design is agreed before you spend time on it.

## Design rules

These come from the [decision records](docs/adr/README.md). A change that breaks one is rejected, however useful.

1. **Diagnostics are code, not a model.** A rule gives the same findings for the same evidence. The model asks questions
   and explains; it never calculates or invents a number.
2. **Unknown is never zero.** A metric that was not collected is `null` and shows up as missing evidence. Never
   substitute `0`.
3. **No numeric confidence.** A finding is a confirmed observation or an inferred explanation, with a rationale.
4. **Read-only by default.** Writes are off, narrow, and need out-of-band human approval. Nothing reads or changes more
   than the tool needs.
5. **STDIO carries protocol only.** Never write to stdout; logs go to stderr.
6. **No secrets, no raw payloads.** Do not log, store or return credentials. Message content is allow-listed, bounded
   and redacted.
7. **Real integrations are tested against the real thing.** Fakes are for ports in unit tests only. Do not claim an
   integration works unless a test ran it.

## Set up

You need the .NET 10 SDK (the version in [`global.json`](global.json)), Docker, and about 6 GB of memory for Docker.

```bash
git clone https://github.com/wajahati/KafkaPilot.git && cd KafkaPilot
dotnet build                       # warnings are errors
dotnet test --project tests/KafkaPilot.Tests.Unit       # no Docker needed
```

Integration and MCP tests start real Kafka, PostgreSQL and Prometheus with Testcontainers. On a small machine run one
class at a time (`dotnet test --project tests/KafkaPilot.Tests.Mcp --filter-class '*ToolTests'`) instead of everything.
The [testing guide](docs/testing.md) says what each project covers and what it needs.

To see your change work, start the lab and use it from an MCP client:

```bash
./scripts/lab-up.sh                                    # 3 Kafka brokers, PostgreSQL, Prometheus, Grafana, demo apps
dotnet publish src/KafkaPilot.McpServer -c Release -o artifacts/mcp
python3 scripts/mcp-smoke.py --tool get_cluster_health -- dotnet artifacts/mcp/KafkaPilot.McpServer.dll
./scripts/simulate.sh slow-consumer                    # inject a fault; see docs/failure-simulation.md
```

## Where things live

| Path | What belongs there |
|---|---|
| `src/KafkaPilot.Core` | domain records, ports, options. No dependencies |
| `src/KafkaPilot.Diagnostics` | rules, calculators, evidence collection, incident report |
| `src/KafkaPilot.Infrastructure` | Kafka, PostgreSQL, Prometheus, collector, redaction, audit |
| `src/KafkaPilot.McpServer` | MCP tools, resources, prompts, authorization, HTTP transport |
| `src/KafkaPilot.Api` | REST, approvals, the history collector |
| `tests/` | `Unit`, `Integration`, `Mcp`, `EndToEnd` |
| `docs/` | user and design docs; `docs/adr` holds decisions |

More in [architecture](docs/architecture.md).

## Add a diagnostic rule

1. Write the rule in `src/KafkaPilot.Diagnostics/ClusterRules.cs` or `GroupRules.cs`, deriving from `RuleBase`. It may
   read only the `DiagnosticContext`. Return nothing when evidence is missing, and say what is missing in
   `missingEvidence`.
2. Register it in `DiagnosticEngine.Default`. If it needs a new measurement, add an optional trailing field to
   `DiagnosticContext` and collect it in `EvidenceCollector`, reporting an evidence gap when it cannot be read.
3. Add unit tests in `tests/KafkaPilot.Tests.Unit/RuleTests.cs`: fires, does not fire, and fires nothing when evidence is
   missing. If you read from a real system, add an integration test against it.
4. Document it in [`docs/rules.md`](docs/rules.md) and update the rule count where it appears (`README.md`,
   `docs/architecture.md`, `docs/testing.md`).

## Add an MCP tool

1. Add a method with `[McpServerTool(Name = "...", ReadOnly = true, ...)]` and a `[Description]` on the tool and on every
   parameter, in a class marked `[McpServerToolType]` under `src/KafkaPilot.McpServer`. Validate every argument.
2. Give it a category in `ToolPolicy.cs`. A tool missing from that table is denied on purpose.
3. Cover it in `tests/KafkaPilot.Tests.Mcp`, which runs the real server over stdio.
4. List it in [`docs/tools.md`](docs/tools.md) and in the README table.

## Before you open a pull request

- `dotnet build` has no warnings, and the tests for what you touched pass. Say which you ran.
- New behaviour has a test that fails without it. A bug fix has a test that reproduces the bug.
- Docs match the code. A stale sentence is a bug.
- No secrets, tokens, or personal data in code, tests, logs or the PR text.
- One logical change per pull request. Commit messages say what changed and why in the first line.

If CI fails on something you did not touch, say so in the PR. The end-to-end job only runs weekly or on request; a
maintainer will start it for you when it matters.

## Licence of contributions

KafkaPilot is [Apache-2.0](LICENSE). Unless you say otherwise, a contribution you submit is licensed under the same
terms (section 5 of the licence). There is no separate agreement to sign.
