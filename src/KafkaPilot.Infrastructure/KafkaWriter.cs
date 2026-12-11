using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaPilot.Core;
using Microsoft.Extensions.Logging;

namespace KafkaPilot.Infrastructure;

/// <summary>
/// <see cref="IKafkaWriter"/> with its own connection and credentials, separate from the read path, so a read-only
/// principal can be used for everything except approved writes.
/// </summary>
public sealed class KafkaWriter : IKafkaWriter, IDisposable
{
    private readonly KafkaClusterOptions _options;
    private readonly IAdminClient _admin;
    private readonly IProducer<byte[], byte[]> _producer;
    private readonly ILogger<KafkaWriter> _logger;

    /// <summary>Creates a writer for one cluster.</summary>
    public KafkaWriter(KafkaClusterOptions options, ILogger<KafkaWriter> logger)
    {
        _options = options;
        _logger = logger;
        void Log(IClient _, LogMessage m) => logger.Log((LogLevel)m.LevelAs(LogLevelType.MicrosoftExtensionsLogging), "{Facility}: {Message}", m.Facility, m.Message);
        _admin = new AdminClientBuilder(new AdminClientConfig(new Dictionary<string, string>(options.Properties)) { BootstrapServers = options.BootstrapServers })
            .SetLogHandler(Log).Build();
        _producer = new ProducerBuilder<byte[], byte[]>(new ProducerConfig(new Dictionary<string, string>(options.Properties))
        {
            BootstrapServers = options.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = (int)options.RequestTimeout.TotalMilliseconds,
        }).SetLogHandler(Log).Build();
    }

    /// <inheritdoc />
    public async Task CreateTopicAsync(string topic, int partitions, short replicationFactor, IReadOnlyDictionary<string, string> configs, CancellationToken cancellationToken)
    {
        try
        {
            await _admin.CreateTopicsAsync(
                [new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = replicationFactor, Configs = new Dictionary<string, string>(configs) }],
                new CreateTopicsOptions { RequestTimeout = _options.RequestTimeout, OperationTimeout = _options.RequestTimeout }).WaitAsync(cancellationToken);
        }
        catch (CreateTopicsException e) when (e.Results.Any(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            throw new InvalidOperationException($"Topic '{topic}' already exists.");
        }
    }

    /// <inheritdoc />
    public async Task<(int Partition, long Offset)> ProduceAsync(string topic, int? partition, byte[]? key, byte[] value, CancellationToken cancellationToken)
    {
        var message = new Message<byte[], byte[]> { Key = key!, Value = value };
        var result = partition is { } p
            ? await _producer.ProduceAsync(new TopicPartition(topic, p), message, cancellationToken)
            : await _producer.ProduceAsync(topic, message, cancellationToken);
        return (result.Partition.Value, result.Offset.Value);
    }

    /// <inheritdoc />
    public Task IncreasePartitionsAsync(string topic, int totalPartitions, CancellationToken cancellationToken) =>
        _admin.CreatePartitionsAsync(
            [new PartitionsSpecification { Topic = topic, IncreaseTo = totalPartitions }],
            new CreatePartitionsOptions { RequestTimeout = _options.RequestTimeout, OperationTimeout = _options.RequestTimeout }).WaitAsync(cancellationToken);

    /// <inheritdoc />
    public Task AlterTopicConfigAsync(string topic, IReadOnlyDictionary<string, string> changes, CancellationToken cancellationToken) =>
        _admin.IncrementalAlterConfigsAsync(
            new Dictionary<ConfigResource, List<ConfigEntry>>
            {
                [new ConfigResource { Type = ResourceType.Topic, Name = topic }] =
                    [.. changes.Select(c => new ConfigEntry { Name = c.Key, Value = c.Value, IncrementalOperation = AlterConfigOpType.Set })],
            },
            new IncrementalAlterConfigsOptions { RequestTimeout = _options.RequestTimeout }).WaitAsync(cancellationToken);

    /// <inheritdoc />
    public Task DeleteTopicAsync(string topic, CancellationToken cancellationToken) =>
        _admin.DeleteTopicsAsync([topic], new DeleteTopicsOptions { RequestTimeout = _options.RequestTimeout, OperationTimeout = _options.RequestTimeout }).WaitAsync(cancellationToken);

    /// <inheritdoc />
    public Task CommitOffsetsAsync(string groupId, IReadOnlyList<(TopicPartitionId Id, long Offset)> offsets, CancellationToken cancellationToken) =>
        Task.Run(() =>
        {
            var config = new ConsumerConfig(new Dictionary<string, string>(_options.Properties))
            {
                BootstrapServers = _options.BootstrapServers,
                GroupId = groupId,
                EnableAutoCommit = false,
                EnableAutoOffsetStore = false,
            };
            // Never subscribes: this is a plain commit for a group that has no members, not a member joining.
            using var consumer = new ConsumerBuilder<Ignore, Ignore>(config).Build();
            try
            {
                consumer.Commit(offsets.Select(o => new TopicPartitionOffset(o.Id.Topic, o.Id.Partition, o.Offset)));
            }
            catch (KafkaException e) when (e.Error.Code is ErrorCode.IllegalGeneration or ErrorCode.UnknownMemberId or ErrorCode.RebalanceInProgress)
            {
                _logger.LogWarning("Offset commit for group {GroupId} was refused: {Reason}", groupId, e.Error.Reason);
                throw new InvalidOperationException($"Group '{groupId}' has active members, so its offsets cannot be changed. Stop its consumers first.");
            }
        }, cancellationToken).WaitAsync(cancellationToken);

    /// <inheritdoc />
    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(2));
        _producer.Dispose();
        _admin.Dispose();
    }
}
