using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class BrokerMetricsTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static BrokerMetrics Broker(int id, double? shrinks = 0, double? expands = 0, double? under = 0) =>
        new(id, 1000, 2000, 10, shrinks, expands, under, 0, 5000);

    private static TopicDescription Topic(string name, int partitions, bool isInternal = false) =>
        new(name, isInternal, [.. Enumerable.Range(0, partitions).Select(p => new PartitionDescription(p, 1, [1], [1]))]);

    private static DiagnosticContext Ctx(
        IReadOnlyList<BrokerMetrics>? brokers = null, IReadOnlyList<PartitionSize>? sizes = null, params TopicDescription[] topics) =>
        new(null, topics, null, null, null, null, TimeSpan.FromMinutes(15), new Dictionary<string, long?>(), Now, brokers, sizes);

    private static PartitionSize Size(string topic, int partition, long bytes) => new(new(topic, partition), bytes);

    // IsrChurn

    [Fact]
    public void Churn_names_brokers_whose_isr_shrank_at_least_the_threshold_and_rounds_extrapolated_counts()
    {
        var finding = new IsrChurn(new()).Evaluate(Ctx([Broker(1, 0), Broker(2, 2.97, 3), Broker(3, 2.2)])).Single();

        Assert.Equal((Severity.Warning, FindingKind.ConfirmedObservation), (finding.Severity, finding.Kind));
        var evidence = Assert.Single(finding.Evidence);
        Assert.Equal(("broker-metrics", "broker 2 ISR shrinks and expands in the window", "3 shrinks, 3 expands"), (evidence.Source, evidence.Name, evidence.Value));
        Assert.Contains("on 1 broker(s)", finding.Description);
        Assert.Contains("15 minutes", finding.Description);
    }

    [Fact]
    public void Churn_says_unknown_expands_instead_of_zero()
    {
        var finding = new IsrChurn(new()).Evaluate(Ctx([Broker(1, 5, expands: null)])).Single();

        Assert.Equal("5 shrinks, unknown expands", finding.Evidence[0].Value);
    }

    [Fact]
    public void Churn_is_silent_without_broker_metrics() =>
        Assert.Empty(new IsrChurn(new()).Evaluate(Ctx(null)));

    [Fact]
    public void Churn_is_silent_below_the_threshold_and_for_unreported_counts() =>
        Assert.Empty(new IsrChurn(new()).Evaluate(Ctx([Broker(1, 2), Broker(2, null)])));

    [Fact]
    public void Churn_threshold_is_configurable() =>
        Assert.Single(new IsrChurn(new() { IsrShrinkThreshold = 1 }).Evaluate(Ctx([Broker(1, 1)])));

    // PartitionSizeSkew

    private const long MiB = 1024 * 1024;

    [Fact]
    public void Skew_reports_the_largest_partition_against_the_median()
    {
        var context = Ctx(null, [Size("orders", 0, 2 * MiB), Size("orders", 1, 20 * MiB), Size("orders", 2, 3 * MiB)], Topic("orders", 3));

        var finding = new PartitionSizeSkew(new()).Evaluate(context).Single();

        Assert.Equal((Severity.Info, FindingKind.ConfirmedObservation), (finding.Severity, finding.Kind));
        Assert.Contains("orders[1]", finding.Description);
        Assert.Contains(finding.Evidence, e => e.Name == "median partition of the topic" && e.Value.StartsWith(3 * MiB + " bytes over 3", StringComparison.Ordinal));
        Assert.All(finding.Evidence, e => Assert.Equal("broker-metrics", e.Source));
        Assert.Contains("compaction", finding.ConfidenceRationale);
    }

    [Fact]
    public void Skew_with_an_even_count_uses_the_mean_of_the_middle_two()
    {
        var context = Ctx(null, [Size("t", 0, 0), Size("t", 1, 2 * MiB), Size("t", 2, 4 * MiB), Size("t", 3, 30 * MiB)], Topic("t", 4));

        Assert.Contains(new PartitionSizeSkew(new()).Evaluate(context).Single().Evidence, e => e.Value.StartsWith(3 * MiB + " bytes over 4", StringComparison.Ordinal));
    }

    [Fact]
    public void Skew_is_silent_when_even_the_largest_partition_is_under_the_size_floor() =>
        Assert.Empty(new PartitionSizeSkew(new()).Evaluate(
            Ctx(null, [Size("t", 0, 0), Size("t", 1, 0), Size("t", 2, MiB / 2)], Topic("t", 3))));

    [Fact]
    public void Skew_is_silent_when_partitions_are_similar() =>
        Assert.Empty(new PartitionSizeSkew(new()).Evaluate(
            Ctx(null, [Size("t", 0, 10 * MiB), Size("t", 1, 8 * MiB), Size("t", 2, 9 * MiB)], Topic("t", 3))));

    [Fact]
    public void Skew_ignores_topics_with_fewer_than_three_reporting_partitions_and_internal_topics()
    {
        var context = Ctx(null,
            [Size("two", 0, 0), Size("two", 1, 50 * MiB), Size("__consumer_offsets", 0, 0), Size("__consumer_offsets", 1, 0), Size("__consumer_offsets", 2, 50 * MiB)],
            Topic("two", 3), Topic("__consumer_offsets", 3, isInternal: true));

        // topic "two" has three partitions in metadata but only two reported: the third is unknown, not empty
        Assert.Empty(new PartitionSizeSkew(new()).Evaluate(context));
    }

    [Fact]
    public void Skew_is_silent_without_sizes() =>
        Assert.Empty(new PartitionSizeSkew(new()).Evaluate(Ctx(null, null, Topic("t", 3))));

    // under-replication evidence

    [Fact]
    public void Under_replicated_finding_carries_broker_counters_when_read()
    {
        var topics = new[] { new TopicDescription("t", false, [new(0, 1, [1, 2], [1])]) };
        var context = Ctx([Broker(1, 4, 1), Broker(2, null)], null, topics);

        var finding = new UnderReplicatedPartitions().Evaluate(context).Single();

        Assert.Contains(finding.Evidence, e => e.Source == "broker-metrics" && e.Name.StartsWith("broker 1", StringComparison.Ordinal) && e.Value == "4 shrinks, 1 expands");
        Assert.DoesNotContain(finding.Evidence, e => e.Name.StartsWith("broker 2", StringComparison.Ordinal));
        Assert.DoesNotContain("not available", string.Join(' ', finding.MissingEvidence));
    }

    [Fact]
    public void Under_replicated_finding_names_missing_broker_metrics_when_not_read()
    {
        var topics = new[] { new TopicDescription("t", false, [new(0, 1, [1, 2], [1])]) };

        var finding = new UnderReplicatedPartitions().Evaluate(Ctx(null, null, topics)).Single();

        Assert.Contains("broker metrics are not available", string.Join(' ', finding.MissingEvidence));
    }

    // BrokerEvidence

    private sealed class FakeSource(
        Func<IReadOnlyList<BrokerMetrics>>? brokers = null, Func<IReadOnlyList<PartitionSize>>? sizes = null) : IBrokerMetricsSource
    {
        public TimeSpan? Window { get; private set; }
        public Task<IReadOnlyList<BrokerMetrics>> GetBrokersAsync(TimeSpan window, CancellationToken cancellationToken)
        {
            Window = window;
            return Task.FromResult(brokers?.Invoke() ?? []);
        }

        public Task<IReadOnlyList<PartitionSize>> GetPartitionSizesAsync(CancellationToken cancellationToken) => Task.FromResult(sizes?.Invoke() ?? []);
    }

    [Fact]
    public async Task Without_a_source_the_gap_says_prometheus_is_not_configured()
    {
        var (brokers, sizes, gaps) = await BrokerEvidence.ReadAsync(null, [1], TimeSpan.FromMinutes(5), Ct);

        Assert.Null(brokers);
        Assert.Null(sizes);
        Assert.Contains("not configured", Assert.Single(gaps));
    }

    [Fact]
    public async Task When_no_broker_reports_the_gap_points_at_the_exporter_and_nothing_is_zero()
    {
        var (brokers, _, gaps) = await BrokerEvidence.ReadAsync(new FakeSource(), [1, 2], TimeSpan.FromMinutes(5), Ct);

        Assert.Null(brokers);
        Assert.Contains("JMX exporter", Assert.Single(gaps));
    }

    [Fact]
    public async Task Brokers_that_are_in_the_cluster_but_silent_are_named_as_unknown()
    {
        var source = new FakeSource(() => [Broker(1), Broker(3)], () => [Size("t", 0, 5)]);

        var (brokers, sizes, gaps) = await BrokerEvidence.ReadAsync(source, [1, 2, 3], TimeSpan.FromMinutes(7), Ct);

        Assert.Equal([1, 3], brokers!.Select(b => b.BrokerId));
        Assert.Single(sizes!);
        Assert.Equal(TimeSpan.FromMinutes(7), source.Window);
        var gap = Assert.Single(gaps);
        Assert.Contains("Broker(s) 2", gap);
        Assert.Contains("not zero", gap);
    }

    [Fact]
    public async Task A_failing_source_becomes_a_gap_and_cancellation_still_propagates()
    {
        var failing = new FakeSource(() => throw new HttpRequestException("down"));

        var (brokers, _, gaps) = await BrokerEvidence.ReadAsync(failing, [1], TimeSpan.FromMinutes(5), Ct);

        Assert.Null(brokers);
        Assert.Contains("HttpRequestException", Assert.Single(gaps));
        await Assert.ThrowsAsync<OperationCanceledException>(() => BrokerEvidence.ReadAsync(
            new FakeSource(() => throw new OperationCanceledException()), [1], TimeSpan.FromMinutes(5), Ct));
    }

    // collector and statistics

    private sealed class FakeClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class OneBrokerKafka : IKafkaReader
    {
        public Task<ClusterDescription> DescribeClusterAsync(CancellationToken ct) => Task.FromResult(new ClusterDescription("c", 1, [new(1, "h", 9092, null), new(2, "h", 9093, null)]));
        public Task<IReadOnlyList<TopicDescription>> ListTopicsAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<TopicDescription>>([Topic("orders", 3)]);
        public Task<IReadOnlyDictionary<string, string?>> GetTopicConfigAsync(string topic, CancellationToken ct) => throw new NotSupportedException();
        public Task<IReadOnlyList<string>> ListConsumerGroupsAsync(CancellationToken ct) => throw new NotSupportedException();
        public Task<ConsumerGroup> DescribeConsumerGroupAsync(string groupId, CancellationToken ct) => throw new NotSupportedException();
        public Task<IReadOnlyList<PartitionOffsets>> GetTopicOffsetsAsync(string topic, EndOffsetBasis basis, CancellationToken ct) => throw new NotSupportedException();
        public Task<IReadOnlyDictionary<int, long>> GetOffsetsForTimestampAsync(string topic, DateTimeOffset timestamp, CancellationToken ct) => throw new NotSupportedException();
        public Task<IReadOnlyList<PartitionOffsets>> GetGroupOffsetsAsync(string groupId, EndOffsetBasis basis, CancellationToken ct) => throw new NotSupportedException();
    }

    [Fact]
    public async Task Cluster_and_topic_runs_collect_broker_evidence_over_the_configured_window()
    {
        var source = new FakeSource(() => [Broker(1, 4)], () => [Size("orders", 0, 9)]);
        var options = new DiagnosticOptions { BrokerMetricsWindow = TimeSpan.FromMinutes(30) };
        var collector = new EvidenceCollector(new OneBrokerKafka(), new FakeClock(), new TrendOptions(), options, "local", null, null, source);

        var (cluster, clusterGaps) = await collector.CollectClusterAsync(Ct);
        var (topic, topicGaps) = await collector.CollectTopicAsync("orders", null, Ct);

        foreach (var (context, gaps) in new[] { (cluster, clusterGaps), (topic, topicGaps) })
        {
            Assert.Equal(TimeSpan.FromMinutes(30), context.MetricsWindow);
            Assert.Equal([1], context.Brokers!.Select(b => b.BrokerId));
            Assert.Single(context.PartitionSizes!);
            Assert.Contains("Broker(s) 2", Assert.Single(gaps));
        }

        // the default engine turns that evidence into a finding
        Assert.Contains("IsrChurn", DiagnosticEngine.Default(options).Run(cluster, clusterGaps).Findings.Select(f => f.RuleId));
    }

    [Fact]
    public void Statistics_carry_broker_metrics_and_the_gaps_passed_in()
    {
        var cluster = new ClusterDescription("c", 1, [new(1, "h", 9092, null)]);

        var stats = ClusterAnalysis.Statistics(cluster, [Topic("t", 1)], [Broker(1)], ["Broker(s) 2 reported no metrics."]);

        Assert.Equal([1], stats.BrokerMetrics!.Select(b => b.BrokerId));
        Assert.Equal(["Broker(s) 2 reported no metrics."], stats.NotCollected);
        Assert.Null(ClusterAnalysis.Statistics(cluster, [Topic("t", 1)]).BrokerMetrics);
    }
}
