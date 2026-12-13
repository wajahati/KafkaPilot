using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using KafkaPilot.Infrastructure;
using Xunit;

namespace KafkaPilot.Tests.Integration;

public class BrokerMetricsTests(BrokerMetricsFixture fixture) : IClassFixture<BrokerMetricsFixture>
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Reads_what_a_real_broker_reports_and_keeps_reported_zeros_apart_from_unknowns()
    {
        var broker = Assert.Single(await fixture.Source.GetBrokersAsync(TimeSpan.FromMinutes(2), Ct));

        Assert.Equal(1, broker.BrokerId);
        Assert.True(broker.BytesInPerSecond > 0);
        Assert.True(broker.MessagesInPerSecond > 0);
        Assert.NotNull(broker.BytesOutPerSecond);            // reported, whatever its value
        Assert.Equal(0, broker.IsrShrinks);                  // a counter that exists and did not move
        Assert.Equal(0, broker.IsrExpands);
        Assert.Equal(0, broker.UnderReplicatedPartitions);
        Assert.Equal(0, broker.UnderMinIsrPartitions);
        Assert.True(broker.LogBytes > BrokerMetricsFixture.BigPartitionBytes);
    }

    [Fact]
    public async Task Partition_sizes_cover_user_topics_with_the_big_partition_first_and_no_internal_topics()
    {
        var sizes = await fixture.Source.GetPartitionSizesAsync(Ct);

        Assert.DoesNotContain(sizes, s => s.Id.Topic.StartsWith("__", StringComparison.Ordinal));
        var mine = sizes.Where(s => s.Id.Topic == BrokerMetricsFixture.SkewedTopic).OrderBy(s => s.Id.Partition).ToList();
        Assert.Equal([0, 1, 2], mine.Select(s => s.Id.Partition));
        Assert.True(mine[0].Bytes >= BrokerMetricsFixture.BigPartitionBytes);
        Assert.True(mine[1].Bytes < 100_000);   // a trickle of 1 KiB records keeps the counters moving
    }

    [Fact]
    public async Task A_cluster_run_names_the_skewed_partition_from_live_broker_data_and_no_false_alarms()
    {
        var collector = new EvidenceCollector(fixture.Reader, TimeProvider.System, new TrendOptions(), new DiagnosticOptions(), "local", null, null, fixture.Source);

        var (context, gaps) = await collector.CollectClusterAsync(Ct);
        var report = DiagnosticEngine.Default(new()).Run(context, gaps);

        var skew = Assert.Single(report.Findings, f => f.RuleId == "PartitionSizeSkew");
        Assert.Contains($"{BrokerMetricsFixture.SkewedTopic}[0]", skew.Description);
        Assert.All(skew.Evidence, e => Assert.Equal("broker-metrics", e.Source));
        Assert.DoesNotContain(report.Findings, f => f.RuleId is "IsrChurn" or "UnderReplicatedPartitions" or "PartitionOffline");
        Assert.Empty(report.EvidenceGaps);
    }

    [Fact]
    public async Task A_broker_that_nobody_scrapes_is_named_unknown_and_never_zero()
    {
        var (brokers, _, gaps) = await BrokerEvidence.ReadAsync(fixture.Source, [1, 2], TimeSpan.FromMinutes(2), Ct);

        Assert.Equal([1], brokers!.Select(b => b.BrokerId));
        Assert.Contains("Broker(s) 2", Assert.Single(gaps));
    }
}
