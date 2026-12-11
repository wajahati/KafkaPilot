using System.ComponentModel;
using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using ModelContextProtocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Read-only Kafka tools. Each one only collects through <see cref="IKafkaReader"/> and delegates analysis.</summary>
[McpServerToolType]
public sealed class KafkaTools(IKafkaReader kafka, TimeProvider clock)
{
    [McpServerTool(Name = "get_cluster_health", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Cluster health verdict: offline and under-replicated partitions, brokers missing from membership.")]
    public async Task<ClusterHealthReport> GetClusterHealth(CancellationToken cancellationToken) =>
        ClusterHealth.Assess(
            await kafka.DescribeClusterAsync(cancellationToken),
            await kafka.ListTopicsAsync(cancellationToken),
            clock.GetUtcNow());

    [McpServerTool(Name = "describe_cluster", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Cluster id and brokers. On KRaft the controller id is a routing broker, not the quorum leader.")]
    public Task<ClusterDescription> DescribeCluster(CancellationToken cancellationToken) =>
        kafka.DescribeClusterAsync(cancellationToken);

    [McpServerTool(Name = "list_brokers", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Brokers currently in the cluster.")]
    public async Task<IReadOnlyList<BrokerInfo>> ListBrokers(CancellationToken cancellationToken) =>
        (await kafka.DescribeClusterAsync(cancellationToken)).Brokers;

    [McpServerTool(Name = "list_topics", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Topics with partition count and replication factor.")]
    public async Task<IReadOnlyList<TopicSummary>> ListTopics(
        [Description("Include internal topics such as __consumer_offsets.")] bool includeInternal = false,
        CancellationToken cancellationToken = default) =>
        [.. (await kafka.ListTopicsAsync(cancellationToken))
            .Where(t => includeInternal || !t.IsInternal)
            .Select(t => new TopicSummary(t.Name, t.Partitions.Count, t.Partitions.Count == 0 ? 0 : t.Partitions.Max(p => p.Replicas.Count)))];

    [McpServerTool(Name = "describe_topic", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Leader, replicas and in-sync replicas of every partition of a topic.")]
    public async Task<TopicDescription> DescribeTopic([Description("Topic name.")] string topic, CancellationToken cancellationToken)
    {
        ValidateTopic(topic);
        return (await kafka.ListTopicsAsync(cancellationToken)).FirstOrDefault(t => t.Name == topic)
            ?? throw new ResourceNotFoundException("Topic", topic);
    }

    [McpServerTool(Name = "get_topic_configuration", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Effective configuration of a topic; sensitive values are omitted.")]
    public Task<IReadOnlyDictionary<string, string?>> GetTopicConfiguration([Description("Topic name.")] string topic, CancellationToken cancellationToken)
    {
        ValidateTopic(topic);
        return kafka.GetTopicConfigAsync(topic, cancellationToken);
    }

    [McpServerTool(Name = "list_consumer_groups", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Ids of all consumer groups.")]
    public Task<IReadOnlyList<string>> ListConsumerGroups(CancellationToken cancellationToken) =>
        kafka.ListConsumerGroupsAsync(cancellationToken);

    [McpServerTool(Name = "describe_consumer_group", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("State, members and partition assignments of a consumer group.")]
    public Task<ConsumerGroup> DescribeConsumerGroup([Description("Consumer group id.")] string groupId, CancellationToken cancellationToken)
    {
        ValidateGroup(groupId);
        return kafka.DescribeConsumerGroupAsync(groupId, cancellationToken);
    }

    [McpServerTool(Name = "analyze_consumer_lag", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Current per-partition and total lag of a consumer group. Unknown lag is null, never zero. Does not commit offsets.")]
    public async Task<LagReport> AnalyzeConsumerLag(
        [Description("Consumer group id.")] string groupId,
        [Description("End offset to measure against: HighWatermark (read_uncommitted) or LastStableOffset (read_committed).")]
        EndOffsetBasis basis = EndOffsetBasis.HighWatermark,
        CancellationToken cancellationToken = default)
    {
        ValidateGroup(groupId);
        if (!Enum.IsDefined(basis))
        {
            throw new McpException("basis must be HighWatermark or LastStableOffset.");
        }

        return LagAnalyzer.Analyze(
            await kafka.DescribeConsumerGroupAsync(groupId, cancellationToken),
            await kafka.GetGroupOffsetsAsync(groupId, basis, cancellationToken),
            basis,
            clock.GetUtcNow());
    }

    private static void ValidateTopic(string topic)
    {
        if (!InputRules.IsValidTopic(topic))
        {
            throw new McpException("Invalid topic name: use 1-249 characters from a-z, A-Z, 0-9, '.', '_' and '-'.");
        }
    }

    internal static void ValidateGroup(string groupId)
    {
        if (!InputRules.IsValidGroup(groupId))
        {
            throw new McpException("Invalid consumer group id: 1-255 characters without control characters.");
        }
    }

}

/// <summary>One line of the topic list.</summary>
public sealed record TopicSummary(string Name, int Partitions, int ReplicationFactor);
