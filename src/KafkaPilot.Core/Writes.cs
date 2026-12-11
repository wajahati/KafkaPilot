namespace KafkaPilot.Core;

/// <summary>
/// Changes to a cluster. Every call must already have been approved: implementations do not ask, and are never
/// reachable except through the approval gate. Kept apart from <see cref="IKafkaReader"/> so that read paths cannot write.
/// </summary>
public interface IKafkaWriter
{
    /// <summary>Creates a topic. Fails if it exists.</summary>
    Task CreateTopicAsync(string topic, int partitions, short replicationFactor, IReadOnlyDictionary<string, string> configs, CancellationToken cancellationToken);

    /// <summary>Appends one record with acks=all and idempotence, and returns where it landed.</summary>
    Task<(int Partition, long Offset)> ProduceAsync(string topic, int? partition, byte[]? key, byte[] value, CancellationToken cancellationToken);

    /// <summary>Raises a topic's partition count to <paramref name="totalPartitions"/>. Kafka cannot lower it.</summary>
    Task IncreasePartitionsAsync(string topic, int totalPartitions, CancellationToken cancellationToken);

    /// <summary>Sets topic configuration values.</summary>
    Task AlterTopicConfigAsync(string topic, IReadOnlyDictionary<string, string> changes, CancellationToken cancellationToken);

    /// <summary>Deletes a topic and its data.</summary>
    Task DeleteTopicAsync(string topic, CancellationToken cancellationToken);

    /// <summary>Commits offsets for a group that has no active members.</summary>
    Task CommitOffsetsAsync(string groupId, IReadOnlyList<(TopicPartitionId Id, long Offset)> offsets, CancellationToken cancellationToken);
}
