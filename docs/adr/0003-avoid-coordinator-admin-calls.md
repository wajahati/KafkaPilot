# 3. Avoid the coordinator-based admin calls of the Kafka client

Status: accepted, revisit when a fixed client ships

**Context.** Confluent.Kafka 2.16.0 has three defects that kill the process, uncatchably, when a broker does not
answer or restarts: a double free in `ListConsumerGroupsAsync`
([#2691](https://github.com/confluentinc/confluent-kafka-dotnet/issues/2691), fix proposed in PR #2706), a null
dereference in `ListConsumerGroupOffsets` ([librdkafka#5611](https://github.com/confluentinc/librdkafka/pull/5611)),
and an assertion failure in coordinator requests ([librdkafka#4605](https://github.com/confluentinc/librdkafka/issues/4605)).
All were reproduced on Linux. The tool is most needed during exactly such outages.

**Decision.** Group state comes from `ListGroups`; committed offsets come from a short-lived consumer that uses the
inspected group's id only to ask the broker. It never subscribes, assigns or commits. Both survived repeated broker
restarts where the admin calls crashed every time. Tests keep the guarantee: offsets, group state and the group
list stay unchanged, and calls against an unreachable broker raise errors.

**Consequences.** Groups on the new rebalance protocol (KIP-848) show state `Unknown` and no members; their lag
still works. `group.instance.id` is not available. Offsets are requested for every partition of every non-internal
topic. Group calls go through a short-lived admin client, because the long-lived one keeps failing them for as long as a broker
that it saw stop stays down; the stored lag history had no gap in a 60 second broker stop in the lab. A group created during an
outage is first recorded after it. Details in [architecture](../architecture.md#client-library-defects).

**A fourth behaviour of the same call.** `ListGroup(id)` asks every broker for its groups, and librdkafka keeps one error
field for all the answers (`rd_kafka_ListGroups_resp_cb`): a broker that answers with other groups resets it to success. A
coordinator that answers "loading" or "not coordinator" can therefore be forgotten, and the call returns success with no group,
which looks like an unknown group. That is read from the source and has not been reproduced, because it depends on the order of
the answers. What was reproduced, restarting the coordinator broker of a lab group while reading it twice a second: 2 of 168 reads
failed with `GroupLoadInProgress`. So the reader repeats a group read that fails fast with a coordinator error (up to five more
times) and asks again, up to four reads in all, before it reports a group as not found. After that change the same experiment had
0 failures in 170 reads. An unknown group now takes about a second longer to be reported.
