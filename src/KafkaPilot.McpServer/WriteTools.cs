using System.ComponentModel;
using System.Globalization;
using System.Text;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using ModelContextProtocol;
using ModelContextProtocol.Server;

namespace KafkaPilot.McpServer;

/// <summary>Where reset_consumer_offsets should move a group.</summary>
public enum OffsetTarget
{
    /// <summary>The oldest retained record of each partition (replays everything still available).</summary>
    Earliest,
    /// <summary>The end of each partition (skips everything currently in the topic).</summary>
    Latest,
    /// <summary>A given offset in one partition.</summary>
    Offset,
    /// <summary>The first record at or after a time, in each partition.</summary>
    Timestamp,
}

/// <summary>
/// Changes to a cluster. Disabled unless the Write (and for deletion, Destructive) category is enabled, limited to
/// allow-listed topics, and every call goes through <see cref="ApprovalGate"/>: the first call only records a request.
/// </summary>
[McpServerToolType]
public sealed class WriteTools(
    IKafkaReader reader, IKafkaWriter writer, ApprovalGate gate, WriteOptions options, ApprovalStore? store = null)
{
    private const string TwoStep = " Two steps: the first call only records an approval request and changes nothing; after a human approves it, call again with the same parameters and approvalId.";
    private readonly TopicAllowList _allowed = new(options.AllowedTopics);
    private readonly HashSet<string> _configKeys = [.. options.AllowedConfigKeys.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)];

    [McpServerTool(Name = "get_approval_status", ReadOnly = true, OpenWorld = false, UseStructuredContent = true)]
    [Description("Status of an approval request this caller made: Pending, Approved, Rejected, Executed, Failed, with what it covers and when it expires.")]
    public async Task<ApprovalView> GetApprovalStatus([Description("The approvalId returned by a write tool.")] string approvalId, CancellationToken cancellationToken)
    {
        var row = store is not null && Guid.TryParse(approvalId, out var id) ? await store.GetAsync(id, cancellationToken) : null;
        // Another caller's requests look the same as missing ones.
        return row is null || row.RequestedBy != CurrentCaller.Get().Name
            ? throw new ResourceNotFoundException("Approval request", approvalId)
            : new(row.Id, row.Tool, row.Summary, row.Status, row.RequestedAt, row.ExpiresAt, row.DecidedBy, row.Result);
    }

    [McpServerTool(Name = "create_topic", ReadOnly = false, Destructive = false, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Create a topic. Needs human approval." + TwoStep)]
    public Task<WriteResult> CreateTopic(
        [Description("Topic name; must match the write allow-list.")] string name,
        [Description("Number of partitions.")] int partitions = 3,
        [Description("Replication factor.")] short replicationFactor = 3,
        [Description("Optional topic configuration (only allowed keys).")] Dictionary<string, string>? configs = null,
        [Description("Approval id from the first call.")] string? approvalId = null,
        CancellationToken cancellationToken = default)
    {
        configs ??= [];
        return gate.RunAsync("create_topic", Parameters(("name", name), ("partitions", partitions), ("replicationFactor", replicationFactor), ("configs", new SortedDictionary<string, string>(configs))), approvalId,
            async ct =>
            {
                CheckTopic(name);
                CheckConfig(configs);
                if (partitions < 1 || partitions > options.MaxPartitions)
                {
                    throw new McpException($"partitions must be between 1 and {options.MaxPartitions}.");
                }

                var brokers = (await reader.DescribeClusterAsync(ct)).Brokers.Count;
                if (replicationFactor < 1 || replicationFactor > brokers)
                {
                    throw new McpException($"replicationFactor must be between 1 and the number of brokers ({brokers}).");
                }

                if ((await reader.ListTopicsAsync(ct)).Any(t => t.Name == name))
                {
                    throw new McpException($"Topic '{name}' already exists.");
                }

                return $"Create topic '{name}' with {partitions} partition(s), replication factor {replicationFactor}{(configs.Count == 0 ? "" : ", config " + string.Join(", ", configs.OrderBy(c => c.Key).Select(c => $"{c.Key}={c.Value}")))}.";
            },
            async ct =>
            {
                await writer.CreateTopicAsync(name, partitions, replicationFactor, configs, ct);
                return $"Topic '{name}' created.";
            }, cancellationToken);
    }

    [McpServerTool(Name = "produce_message", ReadOnly = false, Destructive = false, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Append one record to a topic. Needs human approval." + TwoStep)]
    public Task<WriteResult> ProduceMessage(
        [Description("Topic name; must match the write allow-list.")] string topic,
        [Description("Record value (text).")] string value,
        [Description("Record key (text, optional).")] string? key = null,
        [Description("Partition (optional; by key hash when omitted).")] int? partition = null,
        [Description("Approval id from the first call.")] string? approvalId = null,
        CancellationToken cancellationToken = default) =>
        gate.RunAsync("produce_message", Parameters(("topic", topic), ("value", value), ("key", key), ("partition", partition)), approvalId,
            async ct =>
            {
                CheckTopic(topic);
                var size = Encoding.UTF8.GetByteCount(value);
                if (size == 0 || size > options.MaxProduceBytes)
                {
                    throw new McpException($"value must be 1 to {options.MaxProduceBytes} bytes.");
                }

                var found = (await reader.ListTopicsAsync(ct)).FirstOrDefault(t => t.Name == topic) ?? throw new ResourceNotFoundException("Topic", topic);
                if (partition is { } p && (p < 0 || p >= found.Partitions.Count))
                {
                    throw new McpException($"partition must be between 0 and {found.Partitions.Count - 1}.");
                }

                // The approver must see what will be written, so the summary carries the start of the value.
                var preview = value.Length <= 200 ? value : value[..200] + "...";
                return $"Produce {size} byte(s) to '{topic}'{(partition is null ? "" : $" partition {partition}")}{(key is null ? "" : $" with key '{key}'")}: {preview}";
            },
            async ct =>
            {
                var (landedIn, offset) = await writer.ProduceAsync(topic, partition, key is null ? null : Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(value), ct);
                return $"Written to {topic}[{landedIn}] at offset {offset}.";
            }, cancellationToken);

    [McpServerTool(Name = "increase_partitions", ReadOnly = false, Destructive = false, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Raise a topic's partition count. Cannot be undone, and records with the same key may land on a different partition afterwards. Needs human approval." + TwoStep)]
    public Task<WriteResult> IncreasePartitions(
        [Description("Topic name; must match the write allow-list.")] string topic,
        [Description("The new total number of partitions.")] int totalPartitions,
        [Description("Approval id from the first call.")] string? approvalId = null,
        CancellationToken cancellationToken = default) =>
        gate.RunAsync("increase_partitions", Parameters(("topic", topic), ("totalPartitions", totalPartitions)), approvalId,
            async ct =>
            {
                CheckTopic(topic);
                var found = (await reader.ListTopicsAsync(ct)).FirstOrDefault(t => t.Name == topic) ?? throw new ResourceNotFoundException("Topic", topic);
                if (totalPartitions <= found.Partitions.Count || totalPartitions > options.MaxPartitions)
                {
                    throw new McpException($"totalPartitions must be above the current {found.Partitions.Count} and at most {options.MaxPartitions}.");
                }

                return $"Raise '{topic}' from {found.Partitions.Count} to {totalPartitions} partitions. This cannot be undone and changes which partition a key maps to.";
            },
            async ct =>
            {
                await writer.IncreasePartitionsAsync(topic, totalPartitions, ct);
                return $"'{topic}' now has {totalPartitions} partitions.";
            }, cancellationToken);

    [McpServerTool(Name = "alter_topic_config", ReadOnly = false, Destructive = false, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Change allowed configuration keys of a topic (for example retention.ms). Needs human approval." + TwoStep)]
    public Task<WriteResult> AlterTopicConfig(
        [Description("Topic name; must match the write allow-list.")] string topic,
        [Description("Configuration keys and new values.")] Dictionary<string, string> changes,
        [Description("Approval id from the first call.")] string? approvalId = null,
        CancellationToken cancellationToken = default) =>
        gate.RunAsync("alter_topic_config", Parameters(("topic", topic), ("changes", new SortedDictionary<string, string>(changes))), approvalId,
            async ct =>
            {
                CheckTopic(topic);
                if (changes.Count == 0)
                {
                    throw new McpException("changes must name at least one configuration key.");
                }

                CheckConfig(changes);
                var current = await reader.GetTopicConfigAsync(topic, ct);
                return $"Change config of '{topic}': " + string.Join("; ", changes.OrderBy(c => c.Key).Select(c => $"{c.Key} {(current.TryGetValue(c.Key, out var old) ? old : "(unset)")} -> {c.Value}"));
            },
            async ct =>
            {
                await writer.AlterTopicConfigAsync(topic, changes, ct);
                return $"Config of '{topic}' updated.";
            }, cancellationToken);

    [McpServerTool(Name = "reset_consumer_offsets", ReadOnly = false, Destructive = false, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Move an inactive consumer group's committed offsets for one topic: replays or skips records. The group must have no members. Needs human approval." + TwoStep)]
    public Task<WriteResult> ResetConsumerOffsets(
        [Description("Consumer group id (must have no active members).")] string groupId,
        [Description("Topic name; must match the write allow-list.")] string topic,
        [Description("Where to move: Earliest, Latest, Offset (needs partition and offset) or Timestamp.")] OffsetTarget to,
        [Description("Partition, when to is Offset.")] int? partition = null,
        [Description("Offset, when to is Offset.")] long? offset = null,
        [Description("UTC time, when to is Timestamp (ISO 8601).")] string? timestamp = null,
        [Description("Approval id from the first call.")] string? approvalId = null,
        CancellationToken cancellationToken = default) =>
        gate.RunAsync("reset_consumer_offsets", Parameters(("groupId", groupId), ("topic", topic), ("to", to.ToString()), ("partition", partition), ("offset", offset), ("timestamp", timestamp)), approvalId,
            async ct => Describe(await PlanResetAsync(groupId, topic, to, partition, offset, timestamp, ct), groupId, topic, to),
            async ct =>
            {
                var plan = await PlanResetAsync(groupId, topic, to, partition, offset, timestamp, ct);
                await writer.CommitOffsetsAsync(groupId, [.. plan.Select(p => (new TopicPartitionId(topic, p.Partition), p.Target))], ct);
                return $"Offsets of group '{groupId}' on '{topic}' moved ({plan.Count} partition(s)).";
            }, cancellationToken);

    [McpServerTool(Name = "delete_topic", ReadOnly = false, Destructive = true, Idempotent = false, OpenWorld = false, UseStructuredContent = true)]
    [Description("Delete a topic and all its data. Cannot be undone. Needs the Destructive category and human approval." + TwoStep)]
    public Task<WriteResult> DeleteTopic(
        [Description("Topic name; must match the write allow-list.")] string topic,
        [Description("Repeat the topic name to confirm.")] string confirmTopicName,
        [Description("Approval id from the first call.")] string? approvalId = null,
        CancellationToken cancellationToken = default) =>
        gate.RunAsync("delete_topic", Parameters(("topic", topic), ("confirmTopicName", confirmTopicName)), approvalId,
            async ct =>
            {
                CheckTopic(topic);
                if (confirmTopicName != topic)
                {
                    throw new McpException("confirmTopicName must equal the topic name.");
                }

                var offsets = await reader.GetTopicOffsetsAsync(topic, EndOffsetBasis.HighWatermark, ct);
                var records = offsets.Sum(o => (o.End ?? 0) - (o.LogStart ?? 0));
                return $"DELETE topic '{topic}': {offsets.Count} partition(s), about {records} retained record(s). This cannot be undone.";
            },
            async ct =>
            {
                await writer.DeleteTopicAsync(topic, ct);
                return $"Topic '{topic}' deleted.";
            }, cancellationToken);

    private async Task<List<(int Partition, long? Current, long Target)>> PlanResetAsync(
        string groupId, string topic, OffsetTarget to, int? partition, long? offset, string? timestamp, CancellationToken cancellationToken)
    {
        CheckTopic(topic);
        if (!InputRules.IsValidGroup(groupId))
        {
            throw new McpException("Invalid consumer group id.");
        }

        var group = await reader.DescribeConsumerGroupAsync(groupId, cancellationToken);
        if (group.State is not (GroupState.Empty or GroupState.Dead))
        {
            throw new McpException(group.State == GroupState.Unknown
                ? $"Group '{groupId}' has an unknown state (it may use the new rebalance protocol), so it cannot be shown to be inactive."
                : $"Group '{groupId}' is {group.State} with {group.Members.Count} member(s). Stop its consumers first.");
        }

        var bounds = await reader.GetTopicOffsetsAsync(topic, EndOffsetBasis.HighWatermark, cancellationToken);
        var committed = (await reader.GetGroupOffsetsAsync(groupId, EndOffsetBasis.HighWatermark, cancellationToken))
            .Where(o => o.Id.Topic == topic).ToDictionary(o => o.Id.Partition, o => o.Committed);
        IReadOnlyDictionary<int, long>? byTime = null;
        if (to == OffsetTarget.Timestamp)
        {
            byTime = DateTimeOffset.TryParse(timestamp, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var at)
                ? await reader.GetOffsetsForTimestampAsync(topic, at, cancellationToken)
                : throw new McpException("timestamp must be an ISO 8601 UTC time.");
        }

        if (to == OffsetTarget.Offset && (partition is null || offset is null))
        {
            throw new McpException("partition and offset are required when to is Offset.");
        }

        var plan = new List<(int, long?, long)>();
        foreach (var b in bounds.Where(b => b.LogStart is not null && b.End is not null))
        {
            var p = b.Id.Partition;
            if (to == OffsetTarget.Offset && p != partition)
            {
                continue;
            }

            var target = to switch
            {
                OffsetTarget.Earliest => b.LogStart!.Value,
                OffsetTarget.Latest => b.End!.Value,
                OffsetTarget.Offset => offset!.Value,
                _ => byTime![p],
            };
            if (target < b.LogStart || target > b.End)
            {
                throw new McpException($"Offset {target} is outside partition {p} [{b.LogStart}, {b.End}].");
            }

            plan.Add((p, committed.GetValueOrDefault(p), target));
        }

        return plan.Count == 0 ? throw new McpException($"Nothing to reset: no matching partition of '{topic}'.") : plan;
    }

    private static string Describe(List<(int Partition, long? Current, long Target)> plan, string groupId, string topic, OffsetTarget to) =>
        $"Reset group '{groupId}' on '{topic}' to {to}: " + string.Join("; ", plan.Select(p =>
            $"[{p.Partition}] {(p.Current is { } c ? c.ToString() : "no commit")} -> {p.Target}" + (p.Current is { } cur ? $" ({(p.Target >= cur ? "skips" : "replays")} {Math.Abs(p.Target - cur)})" : "")));

    private void CheckTopic(string topic)
    {
        if (!InputRules.IsValidTopic(topic))
        {
            throw new McpException("Invalid topic name: use 1-249 characters from a-z, A-Z, 0-9, '.', '_' and '-'.");
        }

        if (!_allowed.IsAllowed(topic))
        {
            throw new McpException($"Topic '{topic}' is not enabled for writes. Set KafkaPilot__Writes__AllowedTopics to a comma-separated list of topic names (* is a wildcard). Internal topics are never writable.");
        }
    }

    private void CheckConfig(IDictionary<string, string> configs)
    {
        foreach (var (key, value) in configs)
        {
            if (!_configKeys.Contains(key))
            {
                throw new McpException($"Config key '{key}' is not allowed. Allowed: {string.Join(", ", _configKeys.Order())} (KafkaPilot__Writes__AllowedConfigKeys).");
            }

            if (string.IsNullOrWhiteSpace(value) || value.Length > 100 || value.Any(char.IsControl))
            {
                throw new McpException($"Config value for '{key}' is not valid.");
            }
        }
    }

    private static Dictionary<string, object?> Parameters(params (string Name, object? Value)[] values) => values.ToDictionary(v => v.Name, v => v.Value);
}

/// <summary>An approval request as its requester sees it.</summary>
public sealed record ApprovalView(Guid Id, string Tool, string Summary, string Status, DateTimeOffset RequestedAt, DateTimeOffset ExpiresAt, string? DecidedBy, string? Result);
