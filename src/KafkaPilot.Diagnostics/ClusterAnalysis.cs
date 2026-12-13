using KafkaPilot.Core;

namespace KafkaPilot.Diagnostics;

/// <summary>What one broker holds.</summary>
public sealed record BrokerLoad(int BrokerId, string? Host, int Leaders, int Replicas, int InSyncReplicas, bool InMembership);

/// <summary>How leaders and replicas are spread over brokers.</summary>
/// <param name="Brokers">Every broker in membership plus any that only appear in replica lists.</param>
/// <param name="LeaderSkew">Most leaders on one broker minus fewest.</param>
/// <param name="ReplicaSkew">Most replicas on one broker minus fewest.</param>
/// <param name="Balanced">True when both skews are at most one, the best any assignment can do when counts do not divide evenly.</param>
/// <param name="NonPreferredLeaders">Partitions led by a replica other than the first (preferred) one.</param>
/// <param name="Partitions">Partitions examined.</param>
public sealed record PartitionDistribution(IReadOnlyList<BrokerLoad> Brokers, int LeaderSkew, int ReplicaSkew, bool Balanced, int NonPreferredLeaders, int Partitions);

/// <summary>Cluster-wide counts derived from metadata.</summary>
public sealed record ClusterStatistics(
    int Brokers, int Topics, int InternalTopics, int Partitions, int Replicas,
    IReadOnlyDictionary<int, int> PartitionsByReplicationFactor, int UnderReplicatedPartitions, int OfflinePartitions,
    IReadOnlyList<BrokerMetrics>? BrokerMetrics, IReadOnlyList<string> NotCollected);

/// <summary>Distribution and statistics from metadata. Pure functions.</summary>
public static class ClusterAnalysis
{
    /// <summary>Spreads of leaders and replicas over brokers. An idle broker counts as zero, since it is in membership.</summary>
    public static PartitionDistribution Distribute(ClusterDescription cluster, IReadOnlyList<TopicDescription> topics)
    {
        var partitions = topics.SelectMany(t => t.Partitions).ToList();
        var ids = cluster.Brokers.Select(b => b.Id).Concat(partitions.SelectMany(p => p.Replicas)).Distinct().Order().ToList();
        var loads = ids.Select(id => new BrokerLoad(
            id,
            cluster.Brokers.FirstOrDefault(b => b.Id == id)?.Host,
            partitions.Count(p => p.Leader == id),
            partitions.Count(p => p.Replicas.Contains(id)),
            partitions.Count(p => p.InSyncReplicas.Contains(id)),
            cluster.Brokers.Any(b => b.Id == id))).ToList();

        var leaderSkew = loads.Count == 0 ? 0 : loads.Max(l => l.Leaders) - loads.Min(l => l.Leaders);
        var replicaSkew = loads.Count == 0 ? 0 : loads.Max(l => l.Replicas) - loads.Min(l => l.Replicas);
        var nonPreferred = partitions.Count(p => p.Leader is { } leader && p.Replicas.Count > 0 && p.Replicas[0] != leader);
        return new(loads, leaderSkew, replicaSkew, leaderSkew <= 1 && replicaSkew <= 1, nonPreferred, partitions.Count);
    }

    /// <summary>Counts over the whole cluster, with broker metrics when they were read; <paramref name="notCollected"/> says what is missing.</summary>
    public static ClusterStatistics Statistics(
        ClusterDescription cluster, IReadOnlyList<TopicDescription> topics, IReadOnlyList<BrokerMetrics>? brokers = null, IReadOnlyList<string>? notCollected = null)
    {
        var partitions = topics.SelectMany(t => t.Partitions).ToList();
        return new(
            cluster.Brokers.Count,
            topics.Count(t => !t.IsInternal),
            topics.Count(t => t.IsInternal),
            partitions.Count,
            partitions.Sum(p => p.Replicas.Count),
            partitions.GroupBy(p => p.Replicas.Count).OrderBy(g => g.Key).ToDictionary(g => g.Key, g => g.Count()),
            partitions.Count(p => p.IsUnderReplicated),
            partitions.Count(p => p.IsOffline),
            brokers,
            notCollected ?? ["Broker metrics (throughput, ISR changes, log sizes) were not read."]);
    }
}
