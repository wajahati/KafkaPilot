# 10. Writes need out-of-band approval of exactly the requested change

Status: accepted

**Context.** An agent that can change a Kafka cluster can also be wrong, manipulated by content it read, or simply
over-eager. A confirmation prompt shown by the client is not a control: the client, not the server, decides whether
it appears, and an agent can usually answer it.

**Decision.** Every write is two server-side steps. The first call validates and records an approval request and
changes nothing. A human approves it through a different channel (the Api host, a separate approver key) that no MCP
tool can reach. The second call must repeat identical parameters (compared by hash) and the approval id; the server
claims the approval with a single conditional database update, so it runs once even under concurrency. Requesters
cannot approve their own requests, approvals expire, and a used, rejected or mismatched approval never runs.
Write tools are also off by default (a category), limited to allow-listed topics, and use an optional separate Kafka
connection. Offset resets commit for a group that has no members rather than joining it, and refuse any group not shown
to be inactive. The newer coordinator admin call is avoided here too (ADR 3).

**Consequences.** Writes are slower and need a person. The approver must be genuinely separate from the agent: an agent
that can read approver keys or the database can approve itself, which the security guide says. There is no approval UI
yet. If validation fails after an approval is claimed the approval is spent and a new request is needed.
