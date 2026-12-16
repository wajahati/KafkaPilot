# Kafka operations notes

Short reference used by KafkaPilot's resource `kafkapilot://docs/kafka-operations`, written for an agent or person
reading a diagnosis. It covers only what the rules and tools rely on.

## Consumer groups

- States with the classic protocol: `Empty` (no members), `PreparingRebalance` and `CompletingRebalance` (a rebalance
  is in progress), `Stable`, `Dead`. With the newer consumer protocol (KIP-848, `group.protocol=consumer`) the broker
  uses `Empty`, `Assigning`, `Reconciling`, `Stable`, `Dead`.
- KafkaPilot reads state through the older group listing, which shows newer-protocol groups as `Dead` without
  members. It reports their state as `Unknown`; their lag is still read from committed offsets.
- A group only appears to move when it commits. Consumption measured from commits advances in steps of the commit
  interval, and lag includes records that were processed but not yet committed.

## Lag

- Lag = end offset - committed offset. The end offset is the high watermark for `read_uncommitted` consumers and the
  last stable offset for `read_committed` consumers; they differ while transactions are open.
- Offsets are not record counts. Compacted topics and transactional markers leave gaps.
- A partition with no committed offset has **unknown** lag, not zero.
- If the committed offset is below the log start offset, retention deleted records the group never read.
- Committed offsets of an empty group expire after `offsets.retention.minutes` (default 10080, seven days).

## Replication and durability

- A partition is under-replicated when fewer replicas are in sync than assigned; it is offline when it has no leader.
- With `acks=all`, a write succeeds only when at least `min.insync.replicas` replicas have it. A common setup is a
  replication factor of 3 with `min.insync.replicas=2`: one broker can fail without losing data or blocking writes.
- `min.insync.replicas` equal to the replication factor blocks writes when any broker is down.
- Unclean leader election lets an out-of-sync replica lead, which can lose acknowledged records.
- On KRaft clusters the "controller id" that clients see is a broker used for routing requests, not the quorum leader.

## Rebalances

- Common causes: a member joins or leaves, a member misses its session timeout, processing exceeds
  `max.poll.interval.ms`, subscriptions change, or a topic's partition count changes.
- Consumption pauses during classic-protocol rebalances, so frequent rebalances also grow lag.
- Kafka keeps no history of rebalances. Counts come from the application's own metrics.

## Skew

- One busy partition usually means one hot key, or one slow consumer that owns it. Per-partition ingress tells them
  apart: a hot key receives more traffic; a slow consumer does not.

## Useful broker metrics

KafkaPilot reads the throughput, ISR and under-replicated series below from the brokers' JMX exporter (see [metrics](metrics.md)).
It does not read `ActiveControllerCount`.

- `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions`
- `kafka.server:type=ReplicaManager,name=UnderMinIsrPartitionCount`
- `kafka.server:type=ReplicaManager,name=IsrShrinksPerSec` and `IsrExpandsPerSec`
- `kafka.controller:type=KafkaController,name=ActiveControllerCount`
- `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec` and `BytesInPerSec` (per topic with `,topic=<name>`)
