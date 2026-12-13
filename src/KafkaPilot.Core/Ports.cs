namespace KafkaPilot.Core;

/// <summary>Read-only access to one cluster. Implementations must not commit, create or alter anything.</summary>
public interface IKafkaReader
{
    /// <summary>Cluster id, controller and brokers.</summary>
    Task<ClusterDescription> DescribeClusterAsync(CancellationToken cancellationToken);

    /// <summary>All topics with partition placement.</summary>
    Task<IReadOnlyList<TopicDescription>> ListTopicsAsync(CancellationToken cancellationToken);

    /// <summary>Topic configuration as name/value pairs, sensitive values omitted.</summary>
    Task<IReadOnlyDictionary<string, string?>> GetTopicConfigAsync(string topic, CancellationToken cancellationToken);

    /// <summary>Ids of all consumer groups.</summary>
    Task<IReadOnlyList<string>> ListConsumerGroupsAsync(CancellationToken cancellationToken);

    /// <summary>State and members of one group.</summary>
    Task<ConsumerGroup> DescribeConsumerGroupAsync(string groupId, CancellationToken cancellationToken);

    /// <summary>Log start and end offsets of every readable partition of a topic; <see cref="PartitionOffsets.Committed"/> is null.</summary>
    Task<IReadOnlyList<PartitionOffsets>> GetTopicOffsetsAsync(string topic, EndOffsetBasis basis, CancellationToken cancellationToken);

    /// <summary>For each readable partition, the first offset whose timestamp is at or after <paramref name="timestamp"/>, or the end offset when none is.</summary>
    Task<IReadOnlyDictionary<int, long>> GetOffsetsForTimestampAsync(string topic, DateTimeOffset timestamp, CancellationToken cancellationToken);

    /// <summary>Committed, log start and end offsets for every partition the group commits or is assigned.</summary>
    Task<IReadOnlyList<PartitionOffsets>> GetGroupOffsetsAsync(string groupId, EndOffsetBasis basis, CancellationToken cancellationToken);
}

/// <summary>Persisted lag history.</summary>
public interface ILagHistoryStore
{
    /// <summary>Stores one snapshot.</summary>
    Task SaveAsync(string cluster, GroupLag snapshot, CancellationToken cancellationToken);

    /// <summary>Snapshots taken at or after <paramref name="since"/>, oldest first.</summary>
    Task<IReadOnlyList<GroupLag>> GetAsync(string cluster, string groupId, DateTimeOffset since, CancellationToken cancellationToken);
}

/// <summary>Application metrics. Returns null when no monitoring backend has data for the group.</summary>
public interface IConsumerMetricsSource
{
    /// <summary>Measurements for the group over the trailing window.</summary>
    Task<ConsumerMetrics?> GetAsync(string groupId, TimeSpan window, CancellationToken cancellationToken);
}

/// <summary>Broker-side metrics (throughput, ISR changes, log size). Implementations return nothing for brokers that report nothing.</summary>
public interface IBrokerMetricsSource
{
    /// <summary>One entry per broker that reports metrics, measured over the trailing window. Silent brokers are absent.</summary>
    Task<IReadOnlyList<BrokerMetrics>> GetBrokersAsync(TimeSpan window, CancellationToken cancellationToken);

    /// <summary>Log size of every partition of the non-internal topics that some broker reports.</summary>
    Task<IReadOnlyList<PartitionSize>> GetPartitionSizesAsync(CancellationToken cancellationToken);
}
