# 2. History is collected by the Api host, not the MCP server

Status: accepted

**Context.** Trends and rates need snapshots taken on a steady schedule. A stdio MCP server lives only while its
client is connected, so history collected there would have gaps exactly when nobody is looking.

**Decision.** `KafkaPilot.Api` runs a background collector that stores lag snapshots in PostgreSQL. The MCP server
reads them. Without a database the MCP server still answers live questions and reports history as an evidence gap.

**Consequences.** Two processes in a full setup. Snapshots continue while no agent is connected. Server and
collector must agree on the cluster name, which keys the history. If the collector stalls, `/health` reports it and
the history tool withdraws trend direction instead of describing stale data.
