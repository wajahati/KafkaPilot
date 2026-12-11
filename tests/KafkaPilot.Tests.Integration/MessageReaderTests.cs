using System.Text;
using Confluent.Kafka;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace KafkaPilot.Tests.Integration;

public class MessageReaderTests(KafkaFixture kafka) : IClassFixture<KafkaFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private MessageReader Reader(int maxReadBytes = 2 * 1024 * 1024) => new(
        new KafkaClusterOptions { BootstrapServers = kafka.BootstrapServers, RequestTimeout = TimeSpan.FromSeconds(10) },
        new MessageOptions { MaxReadBytes = maxReadBytes }, NullLogger<MessageReader>.Instance);

    [Fact]
    public async Task Reads_the_requested_window_and_stops_at_the_end_offset()
    {
        var all = await Reader().ReadAsync(KafkaFixture.Topic, 0, 5, 10, 100, Ct);
        var limited = await Reader().ReadAsync(KafkaFixture.Topic, 0, 0, 10, 3, Ct);
        var empty = await Reader().ReadAsync(KafkaFixture.Topic, 0, 10, 10, 5, Ct);

        Assert.Equal([5L, 6, 7, 8, 9], all.Select(m => m.Offset));
        Assert.Equal(["5", "6", "7", "8", "9"], all.Select(m => Encoding.UTF8.GetString(m.Value!)));
        Assert.Equal(3, limited.Count);
        Assert.Empty(empty);
        Assert.All(all, m => Assert.NotNull(m.Timestamp));
    }

    [Fact]
    public async Task Reading_never_joins_a_group_or_commits_offsets()
    {
        await Reader().ReadAsync(KafkaFixture.Topic, 1, 0, 10, 10, Ct);

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        Assert.DoesNotContain(admin.ListGroups(TimeSpan.FromSeconds(10)), g => g.Group == MessageReader.InspectorGroupId);
        using var probe = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = kafka.BootstrapServers, GroupId = MessageReader.InspectorGroupId }).Build();
        Assert.All(probe.Committed([new TopicPartition(KafkaFixture.Topic, 1)], TimeSpan.FromSeconds(10)), o => Assert.Equal(Offset.Unset, o.Offset));
    }

    [Fact]
    public async Task A_read_that_returns_nothing_in_time_is_an_error_not_an_empty_topic()
    {
        var reader = new MessageReader(
            new KafkaClusterOptions { BootstrapServers = "does-not-exist.invalid:9092", RequestTimeout = TimeSpan.FromSeconds(2) },
            new MessageOptions(), NullLogger<MessageReader>.Instance);

        await Assert.ThrowsAsync<TimeoutException>(() => reader.ReadAsync("t", 0, 0, 10, 5, Ct));
    }
}
