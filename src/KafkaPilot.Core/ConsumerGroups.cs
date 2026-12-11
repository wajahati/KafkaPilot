namespace KafkaPilot.Core;

/// <summary>
/// Group state as reported by the Kafka client. The client has no values for the KIP-848
/// states Assigning and Reconciling, so such groups can report <see cref="Unknown"/>.
/// </summary>
public enum GroupState
{
    /// <summary>State not reported or not recognised.</summary>
    Unknown,
    /// <summary>Classic protocol rebalance, first phase.</summary>
    PreparingRebalance,
    /// <summary>Classic protocol rebalance, second phase.</summary>
    CompletingRebalance,
    /// <summary>Members hold their assignments.</summary>
    Stable,
    /// <summary>No members and no offsets.</summary>
    Dead,
    /// <summary>No members.</summary>
    Empty,
}

/// <summary>One group member and what it is assigned.</summary>
public sealed record GroupMember(string MemberId, string ClientId, string Host, string? InstanceId, IReadOnlyList<TopicPartitionId> Assignment);

/// <summary>A consumer group's state and members.</summary>
public sealed record ConsumerGroup(string GroupId, GroupState State, string? Assignor, IReadOnlyList<GroupMember> Members);
