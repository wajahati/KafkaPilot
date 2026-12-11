using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class CollectorTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private sealed class FakeClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class FakeKafka(Func<string, IReadOnlyDictionary<string, string?>>? config = null) : IKafkaReader
    {
        public Task<ClusterDescription> DescribeClusterAsync(CancellationToken ct) => Task.FromResult(new ClusterDescription("c", 1, [new(1, "h", 9092, null)]));
        public Task<IReadOnlyList<TopicDescription>> ListTopicsAsync(CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<TopicDescription>>([new("orders", false, [new(0, 1, [1], [1])]), new("other", false, [])]);
        public Task<IReadOnlyDictionary<string, string?>> GetTopicConfigAsync(string topic, CancellationToken ct) =>
            Task.FromResult(config?.Invoke(topic) ?? new Dictionary<string, string?> { ["retention.ms"] = "600000" });
        public Task<IReadOnlyList<PartitionOffsets>> GetTopicOffsetsAsync(string topic, EndOffsetBasis basis, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<PartitionOffsets>>([new(new(topic, 0), null, 0, 100)]);
        public Task<IReadOnlyDictionary<int, long>> GetOffsetsForTimestampAsync(string topic, DateTimeOffset timestamp, CancellationToken ct) =>
            Task.FromResult<IReadOnlyDictionary<int, long>>(new Dictionary<int, long> { [0] = 100 });
        public Task<IReadOnlyList<string>> ListConsumerGroupsAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<string>>(["g"]);
        public Task<ConsumerGroup> DescribeConsumerGroupAsync(string groupId, CancellationToken ct) =>
            Task.FromResult(new ConsumerGroup(groupId, GroupState.Stable, null, [new("m", "c", "h", null, [])]));
        public Task<IReadOnlyList<PartitionOffsets>> GetGroupOffsetsAsync(string groupId, EndOffsetBasis basis, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<PartitionOffsets>>([new(new("orders", 0), 40, 0, 100)]);
    }

    private sealed class FakeHistory(Func<IReadOnlyList<GroupLag>> result) : ILagHistoryStore
    {
        public Task SaveAsync(string cluster, GroupLag snapshot, CancellationToken ct) => Task.CompletedTask;
        public Task<IReadOnlyList<GroupLag>> GetAsync(string cluster, string groupId, DateTimeOffset since, CancellationToken ct) => Task.FromResult(result());
    }

    private sealed class FakeMetrics(Func<ConsumerMetrics?> result) : IConsumerMetricsSource
    {
        public Task<ConsumerMetrics?> GetAsync(string groupId, TimeSpan window, CancellationToken ct) => Task.FromResult(result());
    }

    private static EvidenceCollector Collector(ILagHistoryStore? history = null, IConsumerMetricsSource? metrics = null, IKafkaReader? kafka = null) =>
        new(kafka ?? new FakeKafka(), new FakeClock(), new TrendOptions(), new DiagnosticOptions(), "local", history, metrics);

    [Fact]
    public async Task Without_optional_sources_it_still_collects_and_names_what_is_missing()
    {
        var (context, gaps) = await Collector().CollectGroupAsync("g", TimeSpan.FromMinutes(5), Ct);

        Assert.Equal(60L, context.Lag!.TotalLag);
        Assert.Equal(["orders"], context.Topics.Select(t => t.Name));
        Assert.Equal(600_000L, context.TopicRetentionMs["orders"]);
        Assert.Null(context.Trend);
        Assert.Null(context.Metrics);
        Assert.Contains(gaps, g => g.Contains("Lag history is not configured"));
        Assert.Contains(gaps, g => g.Contains("Application metrics are not configured"));
    }

    [Fact]
    public async Task A_failing_optional_source_becomes_a_gap_and_not_an_error()
    {
        var collector = Collector(
            new FakeHistory(() => throw new InvalidOperationException("secret connection string")),
            new FakeMetrics(() => throw new HttpRequestException("secret url")));

        var (context, gaps) = await collector.CollectGroupAsync("g", TimeSpan.FromMinutes(5), Ct);

        Assert.Null(context.Trend);
        Assert.Contains(gaps, g => g.Contains("Lag history could not be read (InvalidOperationException)"));
        Assert.Contains(gaps, g => g.Contains("Application metrics could not be read (HttpRequestException)"));
        Assert.DoesNotContain(gaps, g => g.Contains("secret"));
    }

    [Fact]
    public async Task Missing_metrics_and_empty_history_are_reported_distinctly()
    {
        var (_, gaps) = await Collector(new FakeHistory(() => []), new FakeMetrics(() => null)).CollectGroupAsync("g", TimeSpan.FromMinutes(5), Ct);

        Assert.Contains(gaps, g => g.Contains("No lag history has been recorded"));
        Assert.Contains(gaps, g => g.Contains("reported no metrics"));
    }

    [Fact]
    public async Task Stale_history_is_flagged_and_loses_its_direction()
    {
        var old = Now.AddMinutes(-30);
        IReadOnlyList<GroupLag> History() => [.. Enumerable.Range(0, 6).Select(i => new GroupLag("g", EndOffsetBasis.HighWatermark,
            [PartitionLag.From(new(new("orders", 0), i * 10, 0, 100 + i * 100))], old.AddSeconds(20 * i)))];

        var (context, gaps) = await Collector(new FakeHistory(History)).CollectGroupAsync("g", TimeSpan.FromHours(1), Ct);

        Assert.Equal(TrendDirection.InsufficientData, context.Trend!.Direction);
        Assert.Contains(gaps, g => g.StartsWith("History is stale"));
    }

    [Fact]
    public async Task Unreadable_retention_is_a_gap_for_that_topic()
    {
        var kafka = new FakeKafka(_ => throw new InvalidOperationException("denied"));

        var (context, gaps) = await Collector(kafka: kafka).CollectGroupAsync("g", TimeSpan.FromMinutes(5), Ct);

        Assert.Null(context.TopicRetentionMs["orders"]);
        Assert.Contains(gaps, g => g.Contains("Retention of topic 'orders' could not be read"));
    }

    [Fact]
    public async Task Cluster_run_collects_all_topics_and_notes_missing_broker_metrics()
    {
        var (context, gaps) = await Collector().CollectClusterAsync(Ct);

        Assert.Equal(2, context.Topics.Count);
        Assert.Null(context.Group);
        Assert.Single(gaps);
    }

    [Fact]
    public async Task Topic_and_partition_evidence_is_scoped_and_missing_ones_are_not_found()
    {
        var (topicContext, _) = await Collector().CollectTopicAsync("orders", null, Ct);
        var (partitionContext, _) = await Collector().CollectTopicAsync("orders", 0, Ct);

        Assert.Equal(["orders"], topicContext.Topics.Select(t => t.Name));
        Assert.Single(partitionContext.Topics[0].Partitions);
        await Assert.ThrowsAsync<ResourceNotFoundException>(() => Collector().CollectTopicAsync("nope", null, Ct));
        await Assert.ThrowsAsync<ResourceNotFoundException>(() => Collector().CollectTopicAsync("orders", 7, Ct));
    }
}
