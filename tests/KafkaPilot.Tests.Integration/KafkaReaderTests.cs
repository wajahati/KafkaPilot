using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;
using Xunit;

namespace KafkaPilot.Tests.Integration;

/// <summary>A real broker with topic "events" (2 partitions, 10 records each) and group "workers".</summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    public const string Topic = "events";
    public const string Group = "workers";

    // Auto-creation stays on so the tests can prove lookups never trigger it.
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:4.4.0")
        .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .Build();

    public KafkaReader Reader { get; private set; } = null!;

    public string BootstrapServers => _kafka.GetBootstrapAddress();

    public async ValueTask InitializeAsync()
    {
        await _kafka.StartAsync();
        var servers = _kafka.GetBootstrapAddress();

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = servers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = Topic, NumPartitions = 2, ReplicationFactor = 1 }]);

        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = servers }).Build();
        for (var partition = 0; partition < 2; partition++)
        {
            for (var i = 0; i < 10; i++)
            {
                await producer.ProduceAsync(new TopicPartition(Topic, partition), new Message<Null, string> { Value = $"{i}" });
            }
        }

        // Commit partition 0 only, at offset 4, then leave the group.
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = servers,
            GroupId = Group,
            EnableAutoCommit = false,
        }).Build();
        // The offsets topic is created on first use, so the very first commit can meet a coordinator that is not ready.
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                consumer.Commit([new TopicPartitionOffset(Topic, 0, 4)]);
                break;
            }
            catch (KafkaException e) when (attempt < 20 && e.Error.Code is ErrorCode.NotCoordinatorForGroup or ErrorCode.GroupLoadInProgress or ErrorCode.GroupCoordinatorNotAvailable)
            {
                await Task.Delay(500);
            }
        }

        consumer.Close();

        Reader = new KafkaReader(new KafkaClusterOptions { BootstrapServers = servers }, NullLogger<KafkaReader>.Instance);
    }

    public async ValueTask DisposeAsync()
    {
        Reader?.Dispose();
        await _kafka.DisposeAsync();
    }
}

public class KafkaReaderTests(KafkaFixture kafka) : IClassFixture<KafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Describes_cluster_topics_and_groups()
    {
        var cluster = await kafka.Reader.DescribeClusterAsync(Ct);
        var topic = (await kafka.Reader.ListTopicsAsync(Ct)).Single(t => t.Name == KafkaFixture.Topic);
        var groups = await kafka.Reader.ListConsumerGroupsAsync(Ct);
        var group = await kafka.Reader.DescribeConsumerGroupAsync(KafkaFixture.Group, Ct);

        Assert.Single(cluster.Brokers);
        Assert.Equal(2, topic.Partitions.Count);
        Assert.All(topic.Partitions, p => Assert.False(p.IsOffline || p.IsUnderReplicated));
        Assert.Contains(KafkaFixture.Group, groups);
        Assert.Equal((GroupState.Empty, 0), (group.State, group.Members.Count));
        Assert.True((await kafka.Reader.GetTopicConfigAsync(KafkaFixture.Topic, Ct)).ContainsKey("retention.ms"));
    }

    [Theory]
    [InlineData(EndOffsetBasis.HighWatermark)]
    [InlineData(EndOffsetBasis.LastStableOffset)]
    public async Task Calculates_lag_and_keeps_never_committed_partitions_unknown(EndOffsetBasis basis)
    {
        var offsets = await kafka.Reader.GetGroupOffsetsAsync(KafkaFixture.Group, basis, Ct);
        var lag = offsets.Select(PartitionLag.From).ToList();

        Assert.Equal([(LagStatus.Ok, 6L), (LagStatus.NoCommittedOffset, null)], lag.Select(l => (l.Status, l.Lag)));
    }

    [Fact]
    public async Task Reading_does_not_change_committed_offsets()
    {
        var before = await kafka.Reader.GetGroupOffsetsAsync(KafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct);
        await kafka.Reader.DescribeConsumerGroupAsync(KafkaFixture.Group, Ct);
        var after = await kafka.Reader.GetGroupOffsetsAsync(KafkaFixture.Group, EndOffsetBasis.HighWatermark, Ct);

        Assert.Equal(before.Select(o => o.Committed), after.Select(o => o.Committed));
        Assert.Equal([4L, null], after.Select(o => o.Committed));

        // Reading must not make the group join or move: still no members, same state.
        var group = await kafka.Reader.DescribeConsumerGroupAsync(KafkaFixture.Group, Ct);
        Assert.Equal((GroupState.Empty, 0), (group.State, group.Members.Count));
    }

    /// <summary>
    /// Regression: calls in the client library crashed the whole process here. On Linux a
    /// reintroduction kills the test run; on macOS the corruption can pass unnoticed.
    /// </summary>
    [Fact]
    public async Task Unreachable_brokers_raise_an_error_instead_of_crashing()
    {
        using var reader = new KafkaReader(
            new KafkaClusterOptions { BootstrapServers = "does-not-exist.invalid:9092", RequestTimeout = TimeSpan.FromSeconds(2) },
            NullLogger<KafkaReader>.Instance);

        for (var i = 0; i < 3; i++)
        {
            await Assert.ThrowsAnyAsync<KafkaException>(() => reader.ListConsumerGroupsAsync(Ct));
            await Assert.ThrowsAnyAsync<KafkaException>(() => reader.DescribeConsumerGroupAsync("any", Ct));
            await Assert.ThrowsAnyAsync<KafkaException>(() => reader.GetGroupOffsetsAsync("any", EndOffsetBasis.HighWatermark, Ct));
        }
    }

    [Fact]
    public async Task Reads_topic_offsets_without_any_group_and_reports_a_missing_topic()
    {
        var offsets = await kafka.Reader.GetTopicOffsetsAsync(KafkaFixture.Topic, EndOffsetBasis.HighWatermark, Ct);

        Assert.Equal([(0, 0L, 10L), (1, 0L, 10L)], offsets.Select(o => (o.Id.Partition, o.LogStart!.Value, o.End!.Value)));
        Assert.All(offsets, o => Assert.Null(o.Committed));
        await Assert.ThrowsAsync<ResourceNotFoundException>(() => kafka.Reader.GetTopicOffsetsAsync("no-such-topic", EndOffsetBasis.HighWatermark, Ct));
        Assert.DoesNotContain(await kafka.Reader.ListTopicsAsync(Ct), t => t.Name == "no-such-topic");
    }

    [Fact]
    public async Task Describes_live_members_with_their_decoded_assignment()
    {
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = "live-classic",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            ClientId = "live-client",
        }).Build();
        consumer.Subscribe(KafkaFixture.Topic);
        for (var i = 0; i < 100 && consumer.Assignment.Count == 0; i++)
        {
            consumer.Consume(TimeSpan.FromMilliseconds(200));
        }

        var group = await kafka.Reader.DescribeConsumerGroupAsync("live-classic", Ct);
        var member = Assert.Single(group.Members);

        Assert.Equal((GroupState.Stable, "live-client"), (group.State, member.ClientId));
        Assert.Equal(
            consumer.Assignment.Select(a => new TopicPartitionId(a.Topic, a.Partition.Value)).OrderBy(a => a.Partition),
            member.Assignment.OrderBy(a => a.Partition));
        consumer.Close();
    }

    [Fact]
    public async Task New_protocol_groups_have_unknown_state_but_readable_lag()
    {
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = "next-gen",
            GroupProtocol = GroupProtocol.Consumer,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(KafkaFixture.Topic);
        ConsumeResult<Ignore, Ignore>? first = null;
        for (var i = 0; i < 100 && first is null; i++)
        {
            first = consumer.Consume(TimeSpan.FromMilliseconds(200));
        }

        consumer.Commit(first!);

        Assert.Contains("next-gen", await kafka.Reader.ListConsumerGroupsAsync(Ct));
        // Listed as Dead without members by the older call: reported as Unknown, never as not found.
        Assert.Equal(GroupState.Unknown, (await kafka.Reader.DescribeConsumerGroupAsync("next-gen", Ct)).State);
        var offsets = await kafka.Reader.GetGroupOffsetsAsync("next-gen", EndOffsetBasis.HighWatermark, Ct);
        Assert.Contains(offsets, o => o.Committed == first!.Offset.Value + 1);
        consumer.Close();
    }

    [Fact]
    public async Task Missing_resources_are_reported_and_not_created()
    {
        await Assert.ThrowsAsync<ResourceNotFoundException>(() => kafka.Reader.GetTopicConfigAsync("no-such-topic", Ct));
        await Assert.ThrowsAsync<ResourceNotFoundException>(() => kafka.Reader.DescribeConsumerGroupAsync("no-such-group", Ct));
        await Assert.ThrowsAsync<ResourceNotFoundException>(
            () => kafka.Reader.GetGroupOffsetsAsync("no-such-group", EndOffsetBasis.HighWatermark, Ct));

        Assert.DoesNotContain(await kafka.Reader.ListTopicsAsync(Ct), t => t.Name == "no-such-topic");
        Assert.DoesNotContain("no-such-group", await kafka.Reader.ListConsumerGroupsAsync(Ct));
    }
}
