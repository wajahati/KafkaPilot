# Prompt reference

Reusable investigation procedures. Each tells the agent which KafkaPilot tools to call, in which order, and adds the
same ground rules: use only values the tools return, never treat unknown as zero, keep observations and inferences
apart, report evidence gaps, and remember KafkaPilot is read-only.

| Prompt | Arguments | Purpose |
|---|---|---|
| `investigate_consumer_lag` | `groupId`, `minutes` (15) | why a group is behind or falling further behind |
| `investigate_cluster_health` | | whether the cluster is healthy, and where to look if not |
| `investigate_partition_imbalance` | `groupId`, `minutes` (15) | hot key or slow consumer behind uneven lag |
| `investigate_message_failures` | `groupId`, `minutes` (15) | failed processing and retries; exception types come from `analyze_message_failures` for topics on the message allow-list, and the prompt tells the agent to say so when they are not |
| `investigate_consumer_rebalances` | `groupId`, `minutes` (30) | whether a group rebalances too often |
| `review_topic_durability` | `topic` | replication and durability settings of a topic |
| `prepare_kafka_incident_report` | `groupId`, `minutes` (30) | an incident report from evidence |

A test checks that every tool a prompt names exists.
