using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>Overall verdict.</summary>
public enum HealthStatus
{
    /// <summary>Every partition has a leader and all replicas are in sync.</summary>
    Healthy,
    /// <summary>Serving, with reduced redundancy.</summary>
    Degraded,
    /// <summary>At least one partition cannot be read or written.</summary>
    Unhealthy,
}

/// <summary>Cluster health derived from one metadata snapshot.</summary>
public sealed record ClusterHealthReport(
    HealthStatus Status,
    string? ClusterId,
    int OnlineBrokers,
    IReadOnlyList<int> MissingBrokerIds,
    int Topics,
    int Partitions,
    IReadOnlyList<TopicPartitionId> OfflinePartitions,
    IReadOnlyList<TopicPartitionId> UnderReplicatedPartitions,
    DateTimeOffset CapturedAt);

/// <summary>Assesses cluster health from metadata.</summary>
public static class ClusterHealth
{
    /// <summary>
    /// A broker is "missing" when it holds replicas but is not in the membership list. A stopped
    /// broker that holds no replicas cannot be detected this way.
    /// </summary>
    public static ClusterHealthReport Assess(ClusterDescription cluster, IReadOnlyList<TopicDescription> topics, DateTimeOffset capturedAt)
    {
        var partitions = topics.SelectMany(t => t.Partitions.Select(p => (Id: new TopicPartitionId(t.Name, p.Partition), Info: p))).ToList();
        var offline = partitions.Where(p => p.Info.IsOffline).Select(p => p.Id).ToList();
        var underReplicated = partitions.Where(p => p.Info.IsUnderReplicated).Select(p => p.Id).ToList();
        var missing = partitions.SelectMany(p => p.Info.Replicas).Distinct()
            .Except(cluster.Brokers.Select(b => b.Id)).Order().ToList();

        var status = offline.Count > 0 ? HealthStatus.Unhealthy
            : underReplicated.Count > 0 || missing.Count > 0 ? HealthStatus.Degraded
            : HealthStatus.Healthy;

        return new(status, cluster.ClusterId, cluster.Brokers.Count, missing, topics.Count, partitions.Count, offline, underReplicated, capturedAt);
    }
}
