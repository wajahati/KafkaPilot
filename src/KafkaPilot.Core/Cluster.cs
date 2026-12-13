namespace KafkaPilot.Core;

/// <summary>A broker as reported by the cluster.</summary>
public sealed record BrokerInfo(int Id, string Host, int Port, string? Rack);

/// <summary>
/// Cluster identity and membership. On KRaft clusters <see cref="ControllerId"/> is a broker chosen
/// for client routing, not the quorum leader. When the controller broker did not answer, the reader falls back to the
/// brokers every live broker lists: <see cref="ControllerId"/> is then null, <see cref="ClusterId"/> is the last one
/// seen (null if none), and racks are not reported.
/// </summary>
public sealed record ClusterDescription(string? ClusterId, int? ControllerId, IReadOnlyList<BrokerInfo> Brokers);

/// <summary>Replica placement of one partition. <see cref="Leader"/> is null when there is none.</summary>
public sealed record PartitionDescription(int Partition, int? Leader, IReadOnlyList<int> Replicas, IReadOnlyList<int> InSyncReplicas)
{
    /// <summary>No leader, so the partition cannot be read or written.</summary>
    public bool IsOffline => Leader is null;

    /// <summary>Fewer replicas in sync than assigned.</summary>
    public bool IsUnderReplicated => InSyncReplicas.Count < Replicas.Count;
}

/// <summary>A topic and its partitions.</summary>
public sealed record TopicDescription(string Name, bool IsInternal, IReadOnlyList<PartitionDescription> Partitions);

/// <summary>Identifies one partition.</summary>
public readonly record struct TopicPartitionId(string Topic, int Partition);
