using Confluent.Kafka;
using KafkaPilot.Core;
using Microsoft.Extensions.Logging;

namespace KafkaPilot.Infrastructure;

/// <summary>
/// <see cref="IMessageReader"/> with a consumer that only ever <c>Assign</c>s a partition: it never subscribes, so it
/// cannot join a group, and auto commit and offset store are off, so it cannot commit.
/// </summary>
public sealed class MessageReader(KafkaClusterOptions options, MessageOptions limits, ILogger<MessageReader> logger) : IMessageReader
{
    /// <summary>Group id the consumer needs to exist. It is never joined and never committed for.</summary>
    public const string InspectorGroupId = "kafkapilot-inspector";

    /// <inheritdoc />
    public Task<IReadOnlyList<RawMessage>> ReadAsync(string topic, int partition, long startOffset, long endOffset, int maxMessages, CancellationToken cancellationToken) =>
        ReadExplainedAsync(topic, partition, startOffset, endOffset, maxMessages, cancellationToken);

    private Task<IReadOnlyList<RawMessage>> ReadExplainedAsync(string topic, int partition, long startOffset, long endOffset, int maxMessages, CancellationToken cancellationToken)
    {
        var errors = new ClientErrors(options.RequestTimeout * 3);
        return errors.RunAsync<IReadOnlyList<RawMessage>>(() => Task.Run<IReadOnlyList<RawMessage>>(() => Read(topic, partition, startOffset, endOffset, maxMessages, errors, cancellationToken), cancellationToken));
    }

    private List<RawMessage> Read(string topic, int partition, long startOffset, long endOffset, int maxMessages, ClientErrors errors, CancellationToken cancellationToken)
    {
        var messages = new List<RawMessage>();
        if (maxMessages <= 0 || startOffset >= endOffset)
        {
            return messages;
        }

        var config = new ConsumerConfig(new Dictionary<string, string>(options.Properties))
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = InspectorGroupId,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AllowAutoCreateTopics = false,
            IsolationLevel = IsolationLevel.ReadUncommitted,
            FetchMaxBytes = limits.MaxReadBytes,
            MaxPartitionFetchBytes = limits.MaxReadBytes,
        };
        using var consumer = new ConsumerBuilder<byte[], byte[]>(config)
            .SetLogHandler((_, m) => logger.Log((LogLevel)m.LevelAs(LogLevelType.MicrosoftExtensionsLogging), "{Facility}: {Message}", m.Facility, m.Message))
            .SetErrorHandler((_, e) => errors.Record(e))
            .Build();
        consumer.Assign(new TopicPartitionOffset(topic, partition, startOffset));

        var deadline = DateTime.UtcNow + options.RequestTimeout;
        long bytes = 0;
        while (messages.Count < maxMessages && bytes < limits.MaxReadBytes && DateTime.UtcNow < deadline)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ConsumeResult<byte[], byte[]>? result;
            try
            {
                result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            }
            catch (ConsumeException e) when (e.Error.Code is ErrorCode.GroupAuthorizationFailed or ErrorCode.GroupCoordinatorNotAvailable or ErrorCode.NotCoordinatorForGroup or ErrorCode.GroupLoadInProgress)
            {
                // The consumer needs a group id to exist but assigns a partition and never joins or commits, so the
                // group coordinator is irrelevant to it. Without this, whether a read worked depended on whether the
                // broker's refusal (no permission on the group) arrived before the first record.
                logger.LogDebug("Ignoring a group coordinator error: {Reason}", e.Error.Reason);
                continue;
            }

            if (result is null || result.IsPartitionEOF)
            {
                continue;
            }

            if (result.Offset.Value >= endOffset)
            {
                break;
            }

            bytes += (result.Message.Key?.Length ?? 0) + (result.Message.Value?.Length ?? 0);
            messages.Add(new(
                new(topic, partition),
                result.Offset.Value,
                result.Message.Timestamp.Type == TimestampType.NotAvailable ? null : result.Message.Timestamp.UtcDateTime,
                result.Message.Key,
                result.Message.Value,
                [.. result.Message.Headers.Select(h => new RawHeader(h.Key, h.GetValueBytes()))]));
            if (result.Offset.Value >= endOffset - 1)
            {
                break;
            }
        }

        // Nothing within the timeout is not "no messages": say so, so a slow or unreachable broker is not read as an empty topic.
        if (messages.Count == 0 && DateTime.UtcNow >= deadline)
        {
            throw new TimeoutException($"No records of {topic}[{partition}] were returned within {options.RequestTimeout.TotalSeconds:0} s.");
        }

        return messages;
    }
}
