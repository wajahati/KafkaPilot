using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class RuleTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
    private static readonly DiagnosticOptions Options = new();

    private static DiagnosticContext Ctx(
        ConsumerGroup? group = null, GroupLag? lag = null, LagTrend? trend = null, ConsumerMetrics? metrics = null,
        IReadOnlyList<TopicDescription>? topics = null, ClusterDescription? cluster = null, Dictionary<string, long?>? retention = null,
        IReadOnlyList<DeadLetterEvidence>? deadLetters = null) =>
        new(cluster, topics ?? [], group, lag, trend, metrics, TimeSpan.FromMinutes(5), retention ?? [], Now, DeadLetters: deadLetters);

    private static ConsumerGroup Group(GroupState state, int members) => new("g", state, null,
        [.. Enumerable.Range(0, members).Select(i => new GroupMember($"m{i}", "c", "h", null, []))]);

    private static GroupLag Lag(params long?[] committedToEnd100) => new("g", EndOffsetBasis.HighWatermark,
        [.. committedToEnd100.Select((c, i) => PartitionLag.From(new(new("orders", i), c, 0, 100)))], Now);

    private static GroupLag LagOf(params long[] lags) => new("g", EndOffsetBasis.HighWatermark,
        [.. lags.Select((l, i) => PartitionLag.From(new(new("orders", i), 1000 - l, 0, 1000)))], Now);

    private static LagTrend Trend(TrendDirection direction = TrendDirection.Growing, double growth = 16, double ingress = 20, double consumed = 4,
        params PartitionRate[] partitions) =>
        new(direction, 10, TimeSpan.FromMinutes(2), growth, 500, ingress, consumed, null, partitions, []);

    private static ConsumerMetrics Metrics(double? processed = null, double? failures = null, double? retries = null,
        double? processingMs = null, double? dependencyMs = null, double? rebalances = null) =>
        new(processed, failures, retries,
            processingMs is { } p ? TimeSpan.FromMilliseconds(p) : null,
            dependencyMs is { } d ? TimeSpan.FromMilliseconds(d) : null, rebalances);

    private static DiagnosticFinding? One(IDiagnosticRule rule, DiagnosticContext context) => rule.Evaluate(context).SingleOrDefault();

    // ConsumerGroupInactive

    [Theory]
    [InlineData(GroupState.Empty, 0, true, Severity.Critical)]
    [InlineData(GroupState.Empty, 0, false, Severity.Warning)]
    [InlineData(GroupState.Stable, 0, false, Severity.Warning)]
    public void Inactive_severity_follows_lag_and_trend(GroupState state, int members, bool growing, Severity expected)
    {
        var finding = One(new ConsumerGroupInactive(), Ctx(Group(state, members), Lag(40), growing ? Trend() : null));

        Assert.Equal((expected, FindingKind.ConfirmedObservation), (finding!.Severity, finding.Kind));
    }

    [Fact]
    public void Inactive_group_without_lag_is_only_informational() =>
        Assert.Equal(Severity.Info, One(new ConsumerGroupInactive(), Ctx(Group(GroupState.Empty, 0), Lag(100)))!.Severity);

    [Theory]
    [InlineData(GroupState.Stable, 2)]
    [InlineData(GroupState.Unknown, 0)] // state unknown: membership cannot be judged
    public void Inactive_stays_silent_for_active_or_unknown_groups(GroupState state, int members) =>
        Assert.Null(One(new ConsumerGroupInactive(), Ctx(Group(state, members), Lag(40))));

    [Fact]
    public void Inactive_names_missing_evidence_it_needs()
    {
        var finding = One(new ConsumerGroupInactive(), Ctx(Group(GroupState.Empty, 0)));

        Assert.Equal(2, finding!.MissingEvidence.Count);
    }

    // ConsumerLagIncreasing

    [Fact]
    public void Lag_increasing_reports_the_measured_slope()
    {
        var finding = One(new ConsumerLagIncreasing(), Ctx(trend: Trend(growth: 16)))!;

        Assert.Contains("16/s", finding.Description);
        Assert.All(finding.Evidence, e => Assert.Equal("lag-history", e.Source));
    }

    [Theory]
    [InlineData(TrendDirection.Stable)]
    [InlineData(TrendDirection.Shrinking)]
    [InlineData(TrendDirection.InsufficientData)]
    public void Lag_increasing_needs_a_growing_trend(TrendDirection direction) =>
        Assert.Null(One(new ConsumerLagIncreasing(), Ctx(trend: Trend(direction))));

    // ConsumerThroughputBelowIngress

    [Fact]
    public void Throughput_below_ingress_fires_and_asks_for_metrics_when_absent()
    {
        var finding = One(new ConsumerThroughputBelowIngress(Options), Ctx(trend: Trend()))!;

        Assert.Contains("4/s", finding.Description);
        Assert.Contains(finding.MissingEvidence, m => m.Contains("Application metrics"));
    }

    [Fact]
    public void Throughput_rationale_says_where_time_goes_when_both_latencies_are_known()
    {
        var finding = One(new ConsumerThroughputBelowIngress(Options), Ctx(trend: Trend(), metrics: Metrics(4, processingMs: 490, dependencyMs: 5)))!;

        Assert.Contains("in the application itself", finding.ConfidenceRationale);
        Assert.Empty(finding.MissingEvidence);
    }

    [Theory]
    [InlineData(20, 19.5)] // within the tolerated shortfall
    [InlineData(0, 0)]     // no traffic at all
    public void Throughput_is_silent_when_consumption_keeps_up(double ingress, double consumed) =>
        Assert.Null(One(new ConsumerThroughputBelowIngress(Options), Ctx(trend: Trend(ingress: ingress, consumed: consumed))));

    [Fact]
    public void Throughput_is_silent_without_a_trend() =>
        Assert.Null(One(new ConsumerThroughputBelowIngress(Options), Ctx()));

    // PartitionLagImbalance

    private static PartitionRate[] Rates(double hot, double others) =>
        [.. Enumerable.Range(0, 6).Select(i => new PartitionRate(new("orders", i), i == 3 ? hot : others, 1))];

    [Fact]
    public void Imbalance_flags_a_hot_partition_and_infers_a_hot_key_from_traffic()
    {
        var finding = One(new PartitionLagImbalance(Options), Ctx(lag: LagOf(36, 36, 47, 923, 41, 42), trend: Trend(partitions: Rates(hot: 16, others: 1))))!;

        Assert.Contains("orders[3]", finding.Description);
        Assert.Contains("hot key", finding.ConfidenceRationale);
        Assert.Empty(finding.MissingEvidence);
    }

    [Fact]
    public void Imbalance_without_skewed_traffic_points_at_the_consumer()
    {
        var finding = One(new PartitionLagImbalance(Options), Ctx(lag: LagOf(36, 36, 47, 923, 41, 42), trend: Trend(partitions: Rates(hot: 1, others: 1))))!;

        Assert.DoesNotContain("hot key", finding.ConfidenceRationale);
        Assert.Contains("owns the partition", finding.ConfidenceRationale);
    }

    [Fact]
    public void Imbalance_without_history_lists_the_missing_ingress()
    {
        var finding = One(new PartitionLagImbalance(Options), Ctx(lag: LagOf(36, 36, 47, 923, 41, 42)))!;

        Assert.Single(finding.MissingEvidence);
    }

    [Theory]
    [InlineData(new long[] { 40, 42, 38, 41, 39, 40 })]      // balanced
    [InlineData(new long[] { 90, 3, 2, 3, 2, 3 })]           // skewed but below the minimum lag
    public void Imbalance_is_silent_when_balanced_or_small(long[] lags) =>
        Assert.Null(One(new PartitionLagImbalance(Options), Ctx(lag: LagOf(lags))));

    [Fact]
    public void Imbalance_ignores_unknown_lag_instead_of_reading_it_as_zero() =>
        Assert.Null(One(new PartitionLagImbalance(Options), Ctx(lag: Lag(null, null, 0))));

    // PartitionOffline / UnderReplicated

    private static TopicDescription Topic(params PartitionDescription[] partitions) => new("orders", false, partitions);

    [Fact]
    public void Offline_partitions_are_critical()
    {
        var finding = One(new PartitionOffline(), Ctx(topics: [Topic(new PartitionDescription(0, null, [1, 2], []), new PartitionDescription(1, 1, [1, 2], [1, 2]))]))!;

        Assert.Equal(Severity.Critical, finding.Severity);
        Assert.Contains("orders[0]", finding.Evidence.Single().Value);
    }

    [Fact]
    public void Offline_is_silent_when_every_partition_has_a_leader() =>
        Assert.Null(One(new PartitionOffline(), Ctx(topics: [Topic(new PartitionDescription(0, 1, [1, 2], [1, 2]))])));

    [Fact]
    public void Under_replicated_names_brokers_that_hold_replicas_but_are_gone()
    {
        var cluster = new ClusterDescription("c", 1, [new(1, "a", 9092, null), new(2, "b", 9092, null)]);
        var finding = One(new UnderReplicatedPartitions(), Ctx(topics: [Topic(new PartitionDescription(0, 1, [1, 3], [1]))], cluster: cluster))!;

        Assert.Contains(finding.Evidence, e => e.Name.Contains("not in the cluster") && e.Value == "3");
        Assert.Single(finding.MissingEvidence);
    }

    [Fact]
    public void Under_replicated_is_silent_when_all_replicas_are_in_sync() =>
        Assert.Null(One(new UnderReplicatedPartitions(), Ctx(topics: [Topic(new PartitionDescription(0, 1, [1, 2], [1, 2]))])));

    // FrequentConsumerRebalances

    [Theory]
    [InlineData(5, true)]
    [InlineData(3, true)]
    [InlineData(2, false)]
    public void Rebalances_fire_at_the_threshold(double count, bool fires) =>
        Assert.Equal(fires, One(new FrequentConsumerRebalances(Options), Ctx(metrics: Metrics(rebalances: count))) is not null);

    [Fact]
    public void Rebalances_are_not_assumed_without_metrics() =>
        Assert.Null(One(new FrequentConsumerRebalances(Options), Ctx()));

    // ConsumerProcessingErrors

    [Theory]
    [InlineData(6, 14, Severity.Critical)]   // 30% of attempts
    [InlineData(0.5, 19.5, Severity.Warning)] // 2.5%
    [InlineData(0.05, 20, Severity.Info)]    // 0.25%
    public void Errors_scale_with_their_share_of_attempts(double failures, double processed, Severity expected) =>
        Assert.Equal(expected, One(new ConsumerProcessingErrors(Options), Ctx(metrics: Metrics(processed, failures)))!.Severity);

    [Fact]
    public void Errors_without_a_success_rate_stay_a_warning_and_say_what_is_missing()
    {
        var finding = One(new ConsumerProcessingErrors(Options), Ctx(metrics: Metrics(failures: 1)))!;

        Assert.Equal(Severity.Warning, finding.Severity);
        Assert.Contains(finding.MissingEvidence, m => m.Contains("Success rate"));
    }

    [Theory]
    [InlineData(0.0)]
    public void Errors_are_silent_when_nothing_failed(double failures) =>
        Assert.Null(One(new ConsumerProcessingErrors(Options), Ctx(metrics: Metrics(20, failures))));

    // DeadLettersAccumulating

    private static DeadLetterEvidence Dead(string source, long inWindow, long retained = 100) => new(source + "-dlq", source, inWindow, retained);

    [Theory]
    [InlineData(12, Severity.Warning)]
    [InlineData(10, Severity.Warning)]
    [InlineData(3, Severity.Info)]
    public void Dead_letters_added_in_the_window_scale_with_their_count(long added, Severity expected)
    {
        var finding = One(new DeadLettersAccumulating(Options), Ctx(deadLetters: [Dead("orders", added)]))!;

        Assert.Equal((expected, FindingKind.ConfirmedObservation), (finding.Severity, finding.Kind));
        Assert.Contains(finding.Evidence, e => e.Source == "kafka-admin" && e.Value == added.ToString());
        Assert.Contains("orders-dlq", finding.Description);
    }

    [Fact]
    public void Dead_letters_are_silent_when_nothing_arrived_in_the_window() =>
        Assert.Null(One(new DeadLettersAccumulating(Options), Ctx(deadLetters: [Dead("orders", 0, retained: 500)])));

    [Fact]
    public void Dead_letters_are_not_assumed_when_they_were_not_collected() =>
        Assert.Empty(new DeadLettersAccumulating(Options).Evaluate(Ctx()));

    [Fact]
    public void Each_dead_letter_topic_that_grew_gets_its_own_finding_in_a_stable_order()
    {
        var findings = new DeadLettersAccumulating(Options).Evaluate(Ctx(deadLetters: [Dead("payments", 4), Dead("orders", 7), Dead("notifications", 0)])).ToList();

        Assert.Equal(["orders-dlq", "payments-dlq"], findings.Select(f => f.Description.Split('\'')[1]));
    }

    [Fact]
    public void Dead_letters_say_that_error_types_and_current_failures_are_not_known()
    {
        var finding = One(new DeadLettersAccumulating(Options), Ctx(deadLetters: [Dead("orders", 5)]))!;

        Assert.Contains(finding.MissingEvidence, m => m.Contains("Error types"));
        Assert.Contains(finding.MissingEvidence, m => m.Contains("still failing"));
        Assert.Contains("record timestamp", finding.ConfidenceRationale);
    }

    // PossibleDownstreamDependencyBottleneck

    [Fact]
    public void Dependency_bottleneck_is_an_inference_not_an_observation()
    {
        var finding = One(new PossibleDownstreamDependencyBottleneck(Options), Ctx(trend: Trend(), metrics: Metrics(4, processingMs: 500, dependencyMs: 400)))!;

        Assert.Equal(FindingKind.InferredExplanation, finding.Kind);
        Assert.Contains("does not prove", finding.ConfidenceRationale);
        Assert.NotEmpty(finding.MissingEvidence);
    }

    [Theory]
    [InlineData(500, 5, TrendDirection.Growing)]      // dependency is a tiny share
    [InlineData(500, 400, TrendDirection.Stable)]     // dependency heavy, but the group is keeping up
    public void Dependency_bottleneck_needs_both_a_heavy_dependency_and_falling_behind(double processingMs, double dependencyMs, TrendDirection direction)
    {
        var keepingUp = direction == TrendDirection.Stable;
        var trend = keepingUp ? Trend(direction, growth: 0, ingress: 20, consumed: 20) : Trend(direction);

        Assert.Null(One(new PossibleDownstreamDependencyBottleneck(Options), Ctx(trend: trend, metrics: Metrics(4, processingMs: processingMs, dependencyMs: dependencyMs))));
    }

    [Fact]
    public void Dependency_bottleneck_is_silent_without_dependency_metrics() =>
        Assert.Null(One(new PossibleDownstreamDependencyBottleneck(Options), Ctx(trend: Trend(), metrics: Metrics(4, processingMs: 500))));

    // ReplayRetentionRisk

    [Fact]
    public void Retention_loss_is_a_confirmed_critical_finding()
    {
        var lag = new GroupLag("g", EndOffsetBasis.HighWatermark, [PartitionLag.From(new(new("orders", 0), 4, 10, 100))], Now);
        var finding = One(new ReplayRetentionRisk(Options), Ctx(lag: lag))!;

        Assert.Equal((Severity.Critical, FindingKind.ConfirmedObservation), (finding.Severity, finding.Kind));
        Assert.Contains("6 offsets", finding.Description);
    }

    [Theory]
    [InlineData(1_200_000L, true)]   // backlog is ~1000 s old against 1200 s retention
    [InlineData(86_400_000L, false)] // a day of retention
    [InlineData(null, false)]        // retention unknown or unlimited
    public void Retention_risk_compares_estimated_age_to_retention(long? retentionMs, bool fires)
    {
        var lag = new GroupLag("g", EndOffsetBasis.HighWatermark, [PartitionLag.From(new(new("orders", 0), 0, 0, 1000))], Now);
        var context = Ctx(lag: lag, trend: Trend(ingress: 1, partitions: [new PartitionRate(new("orders", 0), 1, 0)]),
            retention: new() { ["orders"] = retentionMs });

        var finding = One(new ReplayRetentionRisk(Options), context);

        Assert.Equal(fires, finding is not null);
        Assert.True(finding is null || finding.Kind == FindingKind.InferredExplanation);
    }
}
