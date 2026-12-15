using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaPilot.Core;
using Microsoft.Extensions.Logging;
using GroupState = KafkaPilot.Core.GroupState;
using TopicDescription = KafkaPilot.Core.TopicDescription;

namespace KafkaPilot.Infrastructure;

/// <summary>
/// <see cref="IKafkaReader"/> over the Admin API. Group state comes from the older ListGroups call and
/// committed offsets from short-lived consumers that never subscribe, assign or commit. The newer
/// coordinator-based admin calls are avoided on purpose; see docs/architecture.md, "Client library defects".
/// </summary>
public sealed class KafkaReader : IKafkaReader, IDisposable
{
    private readonly KafkaClusterOptions _options;
    private readonly ILogger<KafkaReader> _logger;
    private readonly IAdminClient _admin;
    private readonly TimeSpan _timeout;
    private readonly ClientErrors _errors;

    /// <summary>Creates a reader for one cluster.</summary>
    public KafkaReader(KafkaClusterOptions options, ILogger<KafkaReader> logger)
    {
        _options = options;
        _logger = logger;
        _timeout = options.RequestTimeout;
        _errors = new ClientErrors(options.RequestTimeout * 3);
        // The default handler writes to the console; stdout belongs to MCP.
        _admin = new AdminClientBuilder(AdminConfig()).SetLogHandler(Log(logger)).SetErrorHandler((_, e) => _errors.Record(e)).Build();
    }

    private AdminClientConfig AdminConfig() => new(new Dictionary<string, string>(_options.Properties)) { BootstrapServers = _options.BootstrapServers };

    // DescribeCluster goes to the controller broker the client last heard of. When that broker has just died the call waits
    // for a metadata refresh (10 s on a host network, 45 s in the Docker lab), which is exactly when someone asks what is wrong
    // with the cluster. So it gets a short time, and any live broker's metadata answers instead.
    private static readonly TimeSpan DescribeClusterWait = TimeSpan.FromSeconds(3);
    private string? _clusterId;

    /// <inheritdoc />
    public Task<ClusterDescription> DescribeClusterAsync(CancellationToken cancellationToken) => _errors.RunAsync<ClusterDescription>(async () =>
    {
        try
        {
            var result = await _admin.DescribeClusterAsync(new DescribeClusterOptions { RequestTimeout = _timeout < DescribeClusterWait ? _timeout : DescribeClusterWait }).WaitAsync(cancellationToken);
            _clusterId = result.ClusterId;
            return new(
                result.ClusterId,
                result.Controller?.Id,
                [.. result.Nodes.OrderBy(n => n.Id).Select(n => new BrokerInfo(n.Id, n.Host, n.Port, n.Rack))]);
        }
        catch (KafkaException e) when (e.Error.Code == ErrorCode.Local_TimedOut)
        {
            // Not the long-lived client: it holds a connection to the broker that stopped answering and sends the request
            // there. A new client treats a broker as usable only after its handshake, so it goes to one that answers.
            var metadata = await WithNewAdminAsync(admin => admin.GetMetadata(_timeout), cancellationToken);
            return new(_clusterId, null, [.. metadata.Brokers.OrderBy(b => b.BrokerId).Select(b => new BrokerInfo(b.BrokerId, b.Host, b.Port, null))]);
        }
    });

    /// <inheritdoc />
    public Task<IReadOnlyList<TopicDescription>> ListTopicsAsync(CancellationToken cancellationToken) => _errors.RunAsync<IReadOnlyList<TopicDescription>>(async () =>
    {
        var metadata = await GetMetadataAsync(cancellationToken);
        return [.. metadata.Topics.OrderBy(t => t.Topic, StringComparer.Ordinal).Select(t => new TopicDescription(
            t.Topic,
            t.Topic.StartsWith("__", StringComparison.Ordinal),
            [.. t.Partitions.OrderBy(p => p.PartitionId).Select(p => new PartitionDescription(
                p.PartitionId, p.Leader < 0 ? null : p.Leader, p.Replicas, p.InSyncReplicas))]))];
    });

    /// <inheritdoc />
    public Task<IReadOnlyDictionary<string, string?>> GetTopicConfigAsync(string topic, CancellationToken cancellationToken) => _errors.RunAsync<IReadOnlyDictionary<string, string?>>(async () =>
    {
        try
        {
            var results = await _admin.DescribeConfigsAsync(
                [new ConfigResource { Type = ResourceType.Topic, Name = topic }],
                new DescribeConfigsOptions { RequestTimeout = _timeout }).WaitAsync(cancellationToken);
            return results[0].Entries.Values
                .Where(e => !e.IsSensitive)
                .ToDictionary(e => e.Name, e => (string?)e.Value);
        }
        catch (DescribeConfigsException e) when (e.Results.Any(r => r.Error.Code == ErrorCode.UnknownTopicOrPart))
        {
            throw new ResourceNotFoundException("Topic", topic);
        }
    });

    /// <inheritdoc />
    public Task<IReadOnlyList<string>> ListConsumerGroupsAsync(CancellationToken cancellationToken) => _errors.RunAsync<IReadOnlyList<string>>(async () =>
        [.. (await ListGroupsAsync(cancellationToken)).Select(g => g.Group).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)]);

    /// <inheritdoc />
    public Task<ConsumerGroup> DescribeConsumerGroupAsync(string groupId, CancellationToken cancellationToken) => _errors.RunAsync<ConsumerGroup>(async () =>
    {
        var info = await ListGroupAsync(groupId, cancellationToken) ?? throw new ResourceNotFoundException("Consumer group", groupId);
        if (info.Error.IsError)
        {
            throw new KafkaException(info.Error);
        }

        // Groups on the new rebalance protocol (KIP-848) are listed as Dead with no members, so their
        // real state is unknown, not "dead".
        var state = info.State == "Dead" && string.IsNullOrEmpty(info.ProtocolType)
            ? GroupState.Unknown
            : Enum.TryParse<GroupState>(info.State, out var parsed) ? parsed : GroupState.Unknown;

        return new(
            info.Group,
            state,
            string.IsNullOrEmpty(info.Protocol) ? null : info.Protocol,
            [.. info.Members.Select(m => new GroupMember(
                m.MemberId, m.ClientId, m.ClientHost, null, ConsumerProtocol.ParseAssignment(m.MemberAssignment)))]);
    });

    /// <inheritdoc />
    public Task<IReadOnlyList<PartitionOffsets>> GetGroupOffsetsAsync(string groupId, EndOffsetBasis basis, CancellationToken cancellationToken) => _errors.RunAsync<IReadOnlyList<PartitionOffsets>>(async () =>
    {
        // Throws ResourceNotFoundException for an unknown group, which otherwise looks like "no commits".
        var group = await DescribeConsumerGroupAsync(groupId, cancellationToken);
        var metadata = await GetMetadataAsync(cancellationToken);
        var all = metadata.Topics
            .Where(t => !t.Topic.StartsWith("__", StringComparison.Ordinal))
            .SelectMany(t => t.Partitions.Select(p => (Id: new TopicPartitionId(t.Topic, p.PartitionId), HasLeader: p.Leader >= 0)))
            .ToList();

        // ponytail: asks about every partition of every topic, because there is no call that lists the
        // topics a group committed to. One request; revisit for clusters with tens of thousands of partitions.
        var committed = (await CommittedAsync(groupId, [.. all.Select(p => new TopicPartition(p.Id.Topic, p.Id.Partition))], cancellationToken))
            .Where(o => o.Offset.Value >= 0)
            .ToDictionary(o => new TopicPartitionId(o.Topic, o.Partition.Value), o => o.Offset.Value);

        // Keep topics the group commits to or is assigned; never-committed partitions of those stay visible.
        var topics = committed.Keys.Concat(group.Members.SelectMany(m => m.Assignment)).Select(p => p.Topic).ToHashSet(StringComparer.Ordinal);
        var partitions = all.Where(p => topics.Contains(p.Id.Topic)).ToList();
        // Leaderless partitions would stall the whole request until it times out.
        var readable = partitions.Where(p => p.HasLeader).Select(p => p.Id).ToList();

        var logStart = await ListOffsetsAsync(readable, OffsetSpec.Earliest(), basis, cancellationToken);
        var end = await ListOffsetsAsync(readable, OffsetSpec.Latest(), basis, cancellationToken);

        return [.. partitions.Select(p => p.Id)
            .OrderBy(p => p.Topic, StringComparer.Ordinal).ThenBy(p => p.Partition)
            .Select(id => new PartitionOffsets(id, Find(committed, id), Find(logStart, id), Find(end, id)))];

        static long? Find(Dictionary<TopicPartitionId, long> offsets, TopicPartitionId id) =>
            offsets.TryGetValue(id, out var offset) ? offset : null;
    });

    /// <inheritdoc />
    public Task<IReadOnlyList<PartitionOffsets>> GetTopicOffsetsAsync(string topic, EndOffsetBasis basis, CancellationToken cancellationToken) => _errors.RunAsync<IReadOnlyList<PartitionOffsets>>(async () =>
    {
        var metadata = await GetMetadataAsync(cancellationToken);
        var found = metadata.Topics.FirstOrDefault(t => t.Topic == topic) ?? throw new ResourceNotFoundException("Topic", topic);
        var partitions = found.Partitions.Select(p => (Id: new TopicPartitionId(topic, p.PartitionId), HasLeader: p.Leader >= 0)).OrderBy(p => p.Id.Partition).ToList();
        var readable = partitions.Where(p => p.HasLeader).Select(p => p.Id).ToList();
        var logStart = await ListOffsetsAsync(readable, OffsetSpec.Earliest(), basis, cancellationToken);
        var end = await ListOffsetsAsync(readable, OffsetSpec.Latest(), basis, cancellationToken);
        return [.. partitions.Select(p => new PartitionOffsets(p.Id, null, logStart.TryGetValue(p.Id, out var s) ? s : null, end.TryGetValue(p.Id, out var e) ? e : null))];
    });

    /// <inheritdoc />
    public Task<IReadOnlyDictionary<int, long>> GetOffsetsForTimestampAsync(string topic, DateTimeOffset timestamp, CancellationToken cancellationToken) => _errors.RunAsync<IReadOnlyDictionary<int, long>>(async () =>
    {
        var offsets = await GetTopicOffsetsAsync(topic, EndOffsetBasis.HighWatermark, cancellationToken);
        var readable = offsets.Where(o => o.End is not null).Select(o => o.Id).ToList();
        var found = await ListOffsetsAsync(readable, OffsetSpec.ForTimestamp(timestamp.ToUnixTimeMilliseconds()), EndOffsetBasis.HighWatermark, cancellationToken);
        // ListOffsets answers -1 (dropped by the helper) when no record is that recent: the position is then the end of the log.
        return offsets.Where(o => o.End is not null).ToDictionary(o => o.Id.Partition, o => found.TryGetValue(o.Id, out var offset) ? offset : o.End!.Value);
    });

    /// <inheritdoc />
    public void Dispose() => _admin.Dispose();

    private static Action<IClient, LogMessage> Log(ILogger logger) =>
        (_, m) => logger.Log((LogLevel)m.LevelAs(LogLevelType.MicrosoftExtensionsLogging), "{Facility}: {Message}", m.Facility, m.Message);

    // Not ListGroupsAsync/ListConsumerGroupsAsync: in Confluent.Kafka 2.16.0 that one frees result errors
    // twice and kills the process when a broker does not answer (confluent-kafka-dotnet issue 2691).
    private async Task<List<GroupInfo>> ListGroupsAsync(CancellationToken cancellationToken) =>
        [.. (await WithNewAdminAsync(admin => admin.ListGroups(_timeout), cancellationToken)).Where(g => g.ProtocolType is "consumer" or "" or null)];

    // An unknown group comes back as null.
    private async Task<GroupInfo?> ListGroupAsync(string groupId, CancellationToken cancellationToken)
    {
        var info = await WithNewAdminAsync(admin => FindGroup(() => admin.ListGroup(groupId, _timeout), groupId, attempts: 4, TimeSpan.FromMilliseconds(400)), cancellationToken);
        return info is not null && info.ProtocolType is "consumer" or "" or null ? info : null;
    }

    // Measured in the lab: a long-lived client that had seen a broker stop failed both calls above for the whole outage
    // (over two minutes), while a new client answered. So group calls go through a new client, as CommittedAsync does
    // with a consumer. The metadata request first waits for it to connect.
    private Task<T> WithNewAdminAsync<T>(Func<IAdminClient, T> call, CancellationToken cancellationToken)
    {
        var errors = new ClientErrors(_timeout * 3);
        return errors.RunAsync(() => Task.Run(() =>
        {
            using var admin = new AdminClientBuilder(AdminConfig()).SetLogHandler(Log(_logger)).SetErrorHandler((_, e) => errors.Record(e)).Build();
            return RetryTransient(() =>
            {
                admin.GetMetadata(_timeout);
                return call(admin);
            });
        }, cancellationToken).WaitAsync(cancellationToken));
    }

    // Reads that fail for a moment and then work. Only reads go through here, and only failures that came back within a second.
    // A refused login or an unreachable cluster takes about the request timeout to fail, so it is not repeated and stays bounded.
    //  - A new client's first requests can fail at once when localhost resolves to an address nothing listens on ([::1] on a Mac),
    //    before the client has tried the next one. The client reconnects within a moment: twice more at most.
    //  - A group coordinator that moved, or is loading the group (seen in the lab when the coordinator broker restarts, for a
    //    few seconds), answers with its own error: up to five more times, a quarter of a second apart.
    internal static T RetryTransient<T>(Func<T> request)
    {
        for (var attempt = 1; ; attempt++)
        {
            var started = Stopwatch.StartNew();
            try
            {
                return request();
            }
            catch (KafkaException e) when (started.Elapsed < TimeSpan.FromSeconds(1) && IsTransient(e.Error.Code, attempt))
            {
                Thread.Sleep(e.Error.Code is ErrorCode.Local_Transport or ErrorCode.Local_AllBrokersDown ? 200 : 250);
            }
        }
    }

    private static bool IsTransient(ErrorCode code, int attempt) => code switch
    {
        ErrorCode.Local_Transport or ErrorCode.Local_AllBrokersDown => attempt < 3,
        ErrorCode.GroupLoadInProgress or ErrorCode.GroupCoordinatorNotAvailable or ErrorCode.NotCoordinatorForGroup => attempt < 6,
        _ => false,
    };

    // ListGroup(id) asks every broker for its groups, and only the group's coordinator lists it. librdkafka keeps one error field
    // for all the answers, and a broker that answers with other groups resets it to success. So when the coordinator answers
    // with an error ("loading", "not coordinator") and another broker answers after it, the error is lost and the call returns
    // success with no group at all. Read in rd_kafka_ListGroups_resp_cb (src/rdkafka.c); not reproduced here, because it depends
    // on the order of the answers. One empty answer therefore does not mean the group is unknown: read again before saying so.
    internal static GroupInfo? FindGroup(Func<GroupInfo?> list, string groupId, int attempts, TimeSpan delay)
    {
        for (var attempt = 1; ; attempt++)
        {
            var info = list();
            if (info?.Group == groupId || attempt >= attempts)
            {
                return info?.Group == groupId ? info : null;
            }

            Thread.Sleep(delay);
        }
    }

    // The consumer uses the inspected group's id only so the broker answers for that group. It never
    // subscribes or assigns, so it cannot join, and auto commit is off, so it cannot commit.
    private Task<List<TopicPartitionOffset>> CommittedAsync(string groupId, List<TopicPartition> partitions, CancellationToken cancellationToken)
    {
        var errors = new ClientErrors(_timeout * 3);
        return errors.RunAsync(() => Task.Run(() =>
        {
            var config = new ConsumerConfig(new Dictionary<string, string>(_options.Properties))
            {
                BootstrapServers = _options.BootstrapServers,
                GroupId = groupId,
                EnableAutoCommit = false,
                EnableAutoOffsetStore = false,
            };
            using var consumer = new ConsumerBuilder<Ignore, Ignore>(config).SetLogHandler(Log(_logger)).SetErrorHandler((_, e) => errors.Record(e)).Build();
            return RetryTransient(() => consumer.Committed(partitions, _timeout));
        }, cancellationToken).WaitAsync(cancellationToken));
    }

    // Asks for all topics: naming one can auto-create it on brokers that allow that.
    private Task<Metadata> GetMetadataAsync(CancellationToken cancellationToken) =>
        Task.Run(() => _admin.GetMetadata(_timeout), cancellationToken).WaitAsync(cancellationToken);

    /// <summary>Offsets for the partitions that answered; failed ones are absent.</summary>
    private async Task<Dictionary<TopicPartitionId, long>> ListOffsetsAsync(
        List<TopicPartitionId> partitions, OffsetSpec spec, EndOffsetBasis basis, CancellationToken cancellationToken)
    {
        if (partitions.Count == 0)
        {
            return [];
        }

        var request = partitions.Select(p => new TopicPartitionOffsetSpec
        {
            TopicPartition = new TopicPartition(p.Topic, p.Partition),
            OffsetSpec = spec,
        });
        var options = new ListOffsetsOptions
        {
            RequestTimeout = _timeout,
            IsolationLevel = basis == EndOffsetBasis.LastStableOffset ? IsolationLevel.ReadCommitted : IsolationLevel.ReadUncommitted,
        };

        List<ListOffsetsResultInfo> infos;
        try
        {
            infos = (await _admin.ListOffsetsAsync(request, options).WaitAsync(cancellationToken)).ResultInfos;
        }
        catch (ListOffsetsException e)
        {
            infos = e.Result.ResultInfos;
        }

        return infos
            .Select(i => i.TopicPartitionOffsetError)
            .Where(o => !o.Error.IsError && o.Offset.Value >= 0)
            .ToDictionary(o => new TopicPartitionId(o.Topic, o.Partition.Value), o => o.Offset.Value);
    }
}
