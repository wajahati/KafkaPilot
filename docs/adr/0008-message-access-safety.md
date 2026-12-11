# 8. Message access is allow-listed, bounded and redacted

Status: accepted

**Context.** Message content is the most sensitive thing KafkaPilot can reach, and whatever a tool returns goes to a
language model. Other Kafka MCP servers consume with a throwaway consumer group per call, on any topic, without
limits or redaction.

**Decision.** Message tools read only topics on an explicit allow-list (empty by default, internal topics never).
Reads use `Assign`, so no group is joined, with auto commit off. Calls are bounded in records, scan size, bytes kept
and bytes read. Content is redacted before it is returned (field names in JSON, recognisable patterns), search runs
on the redacted text so redacted values cannot be probed, and results are labelled untrusted. Search queries are
never stored in the audit trail, only their length. A read that returns nothing in time is an error.

**Consequences.** Message tools do nothing until an operator names topics. Redaction is heuristic and says so; it
lowers risk and does not remove it. An allow-list refusal reads the same for existing and missing topics, so topic
existence is not revealed.
