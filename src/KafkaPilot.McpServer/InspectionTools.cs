using System.ComponentModel;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using ModelContextProtocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Read-only views of brokers, partitions, durability and group assignments.</summary>
[McpServerToolType]
public sealed class InspectionTools(IKafkaReader kafka, TimeProvider clock, IBrokerMetricsSource? brokerMetrics = null)
{
    [McpServerTool(Name = "get_broker_details", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("One broker: address, rack, and what it holds (leaders, replicas, in-sync replicas, topics). Broker configuration is not read.")]
    public async Task<BrokerDetails> GetBrokerDetails([Description("Broker id.")] int brokerId, CancellationToken cancellationToken)
    {
        var cluster = await kafka.DescribeClusterAsync(cancellationToken);
        var topics = await kafka.ListTopicsAsync(cancellationToken);
        var load = ClusterAnalysis.Distribute(cluster, topics).Brokers.FirstOrDefault(b => b.BrokerId == brokerId)
            ?? throw new ResourceNotFoundException("Broker", brokerId.ToString());
        var info = cluster.Brokers.FirstOrDefault(b => b.Id == brokerId);
        return new(brokerId, info?.Host, info?.Port, info?.Rack, load.InMembership, load.Leaders, load.Replicas, load.InSyncReplicas,
            [.. topics.Where(t => t.Partitions.Any(p => p.Replicas.Contains(brokerId))).Select(t => t.Name)],
            load.InMembership ? null : "The broker is not in cluster membership but still holds replicas: it is down or unreachable.");
    }

    [McpServerTool(Name = "get_cluster_metrics", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Cluster-wide counts from metadata (brokers, topics, partitions, replicas, replication factors, under-replicated and offline partitions) and, when the brokers' JMX exporter is scraped by Prometheus, each broker's throughput, ISR shrinks and expands, under-replicated partitions and log size. Null broker fields were not reported (unknown, not zero); notCollected says what is missing.")]
    public async Task<ClusterStatistics> GetClusterMetrics(
        [Description("Window for broker rates and counts, 1 to 1440 minutes.")] int minutes = 15,
        CancellationToken cancellationToken = default)
    {
        if (minutes is < 1 or > 1440)
        {
            throw new McpException("minutes must be between 1 and 1440.");
        }

        var cluster = await kafka.DescribeClusterAsync(cancellationToken);
        var topics = await kafka.ListTopicsAsync(cancellationToken);
        var (brokers, _, gaps) = await BrokerEvidence.ReadAsync(brokerMetrics, cluster.Brokers.Select(b => b.Id), TimeSpan.FromMinutes(minutes), cancellationToken);
        return ClusterAnalysis.Statistics(cluster, topics, brokers, gaps);
    }

    [McpServerTool(Name = "get_partition_details", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("One partition: leader, replicas, in-sync replicas, whether the leader is the preferred replica, and log start and end offsets.")]
    public async Task<PartitionDetails> GetPartitionDetails(
        [Description("Topic name.")] string topic, [Description("Partition number.")] int partition,
        [Description("End offset basis.")] EndOffsetBasis basis = EndOffsetBasis.HighWatermark,
        CancellationToken cancellationToken = default)
    {
        ValidateTopic(topic);
        if (partition is < 0 or > 1_000_000)
        {
            throw new McpException("partition must be between 0 and 1000000.");
        }

        var found = (await kafka.ListTopicsAsync(cancellationToken)).FirstOrDefault(t => t.Name == topic)
            ?? throw new ResourceNotFoundException("Topic", topic);
        var description = found.Partitions.FirstOrDefault(p => p.Partition == partition)
            ?? throw new ResourceNotFoundException("Partition", $"{topic}[{partition}]");
        var offsets = (await kafka.GetTopicOffsetsAsync(topic, basis, cancellationToken)).FirstOrDefault(o => o.Id.Partition == partition);
        return new(topic, description, description.Leader is { } leader && description.Replicas.Count > 0 && description.Replicas[0] == leader,
            offsets?.LogStart, offsets?.End, offsets is { LogStart: { } start, End: { } end } ? end - start : null, basis);
    }

    [McpServerTool(Name = "get_partition_distribution", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("How leaders and replicas are spread over brokers, for the whole cluster or one topic, with skew and partitions not led by their preferred replica.")]
    public async Task<PartitionDistribution> GetPartitionDistribution([Description("Limit to one topic (optional).")] string? topic = null, CancellationToken cancellationToken = default)
    {
        var topics = await kafka.ListTopicsAsync(cancellationToken);
        if (topic is not null)
        {
            ValidateTopic(topic);
            topics = [topics.FirstOrDefault(t => t.Name == topic) ?? throw new ResourceNotFoundException("Topic", topic)];
        }

        return ClusterAnalysis.Distribute(await kafka.DescribeClusterAsync(cancellationToken), topics);
    }

    [McpServerTool(Name = "audit_topic_durability", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Audit a topic's replication factor, min.insync.replicas and unclean leader election against durability practice. Producer settings are not visible.")]
    public async Task<DurabilityAudit> AuditTopicDurability([Description("Topic name.")] string topic, CancellationToken cancellationToken)
    {
        ValidateTopic(topic);
        var found = (await kafka.ListTopicsAsync(cancellationToken)).FirstOrDefault(t => t.Name == topic)
            ?? throw new ResourceNotFoundException("Topic", topic);
        return TopicDurability.Audit(found, await kafka.GetTopicConfigAsync(topic, cancellationToken));
    }

    [McpServerTool(Name = "get_consumer_assignments", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Which member owns which partitions, and partitions of the group's topics that no member owns. Groups on the new rebalance protocol report no members.")]
    public async Task<ConsumerAssignments> GetConsumerAssignments([Description("Consumer group id.")] string groupId, CancellationToken cancellationToken)
    {
        ValidateGroup(groupId);
        var group = await kafka.DescribeConsumerGroupAsync(groupId, cancellationToken);
        var offsets = await kafka.GetGroupOffsetsAsync(groupId, EndOffsetBasis.HighWatermark, cancellationToken);
        var assigned = group.Members.SelectMany(m => m.Assignment).ToHashSet();
        var unassigned = group.Members.Count == 0 ? [] : offsets.Select(o => o.Id).Where(id => !assigned.Contains(id)).OrderBy(id => id.Topic, StringComparer.Ordinal).ThenBy(id => id.Partition).ToList();
        return new(groupId, group.State, group.Assignor, group.Members, unassigned,
            group.State == GroupState.Unknown ? "State and members are unavailable; the group may use the new rebalance protocol." : null);
    }

    [McpServerTool(Name = "get_consumer_offsets", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Committed, log start and end offsets of every partition the group commits or is assigned, with lag status. Unknown values are null.")]
    public async Task<GroupLag> GetConsumerOffsets(
        [Description("Consumer group id.")] string groupId,
        [Description("End offset basis.")] EndOffsetBasis basis = EndOffsetBasis.HighWatermark,
        CancellationToken cancellationToken = default)
    {
        ValidateGroup(groupId);
        var offsets = await kafka.GetGroupOffsetsAsync(groupId, basis, cancellationToken);
        return new(groupId, basis, [.. offsets.Select(PartitionLag.From)], clock.GetUtcNow());
    }

    private static void ValidateTopic(string topic)
    {
        if (!InputRules.IsValidTopic(topic))
        {
            throw new McpException("Invalid topic name: use 1-249 characters from a-z, A-Z, 0-9, '.', '_' and '-'.");
        }
    }

    private static void ValidateGroup(string groupId)
    {
        if (!InputRules.IsValidGroup(groupId))
        {
            throw new McpException("Invalid consumer group id: 1-255 characters without control characters.");
        }
    }
}

/// <summary>A broker and what it holds.</summary>
public sealed record BrokerDetails(
    int BrokerId, string? Host, int? Port, string? Rack, bool InMembership, int Leaders, int Replicas, int InSyncReplicas,
    IReadOnlyList<string> Topics, string? Note);

/// <summary>A partition with its offsets.</summary>
public sealed record PartitionDetails(
    string Topic, PartitionDescription Partition, bool LeaderIsPreferred, long? LogStartOffset, long? EndOffset, long? RetainedOffsets, EndOffsetBasis Basis);

/// <summary>Ownership of partitions within a group.</summary>
public sealed record ConsumerAssignments(
    string GroupId, GroupState State, string? Assignor, IReadOnlyList<GroupMember> Members, IReadOnlyList<TopicPartitionId> UnassignedPartitions, string? Note);
