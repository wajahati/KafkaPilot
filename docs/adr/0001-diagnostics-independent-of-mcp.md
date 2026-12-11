# 1. Diagnostic engine is independent of MCP

Status: accepted

**Context.** The value of the product is in the analysis, and MCP is one way to reach it. Embedding the analysis in
tool handlers would tie it to one protocol and make it hard to test without a client.

**Decision.** Rules, calculators, evidence collection and the report live in `KafkaPilot.Diagnostics`, which depends
only on `KafkaPilot.Core`. The MCP tools and the REST endpoints call it and add validation, limits and formatting.

**Consequences.** The engine is tested without a transport. A different front end (a CLI, a different protocol) can
reuse it. Tool handlers stay thin. The rule interface lives with the rules because nothing else implements it.
