using KafkaPilot.Core;
using KafkaPilot.Diagnostics;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class AnalysisTests
{
    private static readonly ClusterDescription Cluster = new("c", 1, [new(1, "a", 9092, null), new(2, "b", 9092, null)]);

    private static TopicDescription Topic(int? leader, int[] replicas, int[] isr) => new("t", false, [new(0, leader, replicas, isr)]);

    [Theory]
    [InlineData(1, new[] { 1, 2 }, new[] { 1, 2 }, HealthStatus.Healthy)]
    [InlineData(1, new[] { 1, 2 }, new[] { 1 }, HealthStatus.Degraded)]
    [InlineData(1, new[] { 1, 3 }, new[] { 1, 3 }, HealthStatus.Degraded)] // broker 3 absent
    [InlineData(null, new[] { 1, 2 }, new int[0], HealthStatus.Unhealthy)]
    public void Cluster_health_verdict(int? leader, int[] replicas, int[] isr, HealthStatus expected) =>
        Assert.Equal(expected, ClusterHealth.Assess(Cluster, [Topic(leader, replicas, isr)], DateTimeOffset.UnixEpoch).Status);

    [Fact]
    public void Lag_report_explains_inactive_group_and_gaps()
    {
        var report = LagAnalyzer.Analyze(
            new ConsumerGroup("g", GroupState.Empty, null, []),
            [new(new("t", 0), 5, 10, 30), new(new("t", 1), null, 0, 30)],
            EndOffsetBasis.HighWatermark,
            DateTimeOffset.UnixEpoch);

        Assert.Equal((20L, 1), (report.TotalLag, report.KnownPartitions));
        Assert.Contains(report.Notes, n => n.Contains("no active members"));
        Assert.Contains(report.Notes, n => n.Contains("1 partition(s) have no committed offset"));
        Assert.Contains(report.Notes, n => n.Contains("lost 5 offsets"));
    }

    [Fact]
    public void Unknown_group_state_is_explained_and_not_called_inactive()
    {
        var report = LagAnalyzer.Analyze(
            new ConsumerGroup("g", GroupState.Unknown, null, []),
            [new(new("t", 0), 5, 0, 30)], EndOffsetBasis.HighWatermark, DateTimeOffset.UnixEpoch);

        Assert.Contains(report.Notes, n => n.Contains("new rebalance protocol"));
        Assert.DoesNotContain(report.Notes, n => n.Contains("no active members"));
        Assert.Equal(25, report.TotalLag);
    }
}
