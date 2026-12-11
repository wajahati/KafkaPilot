# 6. Unknown offsets and lag are null, never zero

Status: accepted

**Context.** Several existing Kafka MCP servers report a partition with no committed offset as lag 0, or as the
size of the whole log, or as `-1`. Each of these reads as a measurement.

**Decision.** Lag is a value or `null`, with a status saying why: `NoCommittedOffset`, `TruncatedByRetention`,
`CommittedBeyondEnd`, `Unavailable`. Totals include only known partitions and report how many were known. Rates and
trends exclude partitions with incomplete offsets and say so.

**Consequences.** Consumers of the output must handle `null`. The totals can understate the real backlog, and the
report says by how many partitions.
